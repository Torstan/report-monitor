use super::{Config, HttpConfig, Reporter, SeriesHandle, Tags, ThreadRecorder, WorkerThreadInit};
use std::time::Duration;

pub(crate) fn config() -> Config {
    Config {
        namespace: "service".into(),
        service_name: "test-report-server".into(),
        http: HttpConfig {
            endpoint: "http://127.0.0.1:1".into(),
            ..Default::default()
        },
        ..Default::default()
    }
}

#[test]
fn public_reporter_validates_input_and_stops_admission_on_close() {
    fn assert_send_sync<T: Send + Sync>() {}
    fn assert_send<T: Send>() {}
    assert_send_sync::<Reporter>();
    assert_send_sync::<SeriesHandle>();
    assert_send::<ThreadRecorder>();
    assert!(!SeriesHandle::default().is_valid());

    assert!(Reporter::new(Config::default()).is_err());
    let reporter = Reporter::new(config()).unwrap();
    reporter.report(-1, "request", []);
    assert_eq!(reporter.stats().invalid_intervals, 1);
    assert!(Tags::try_from(&["a"; 6][..]).is_err());
    let borrowed = ["fail", "timeout"];
    reporter.report(10, "request", Tags::try_from(&borrowed[..]).unwrap());

    assert!(reporter.register_series("", []).is_err());
    let h1 = reporter.register_series("request", ["succ"]).unwrap();
    let h2 = reporter.register_series("request", ["succ"]).unwrap();
    assert!(h1.is_valid());
    assert_eq!(h1, h2);

    let recorder = reporter.create_thread_recorder().unwrap();
    assert!(!recorder.record(SeriesHandle::INVALID, 10));
    assert!(!recorder.record(h1, -1));
    assert_eq!(reporter.stats().invalid_intervals, 2);
    assert!(recorder.record(h1, 10));

    reporter.close(None).unwrap();
    reporter.report(-1, "closed", ["succ"]);
    assert!(!recorder.record(h1, -1));
    assert!(!recorder.record(h1, 10));
    assert_eq!(reporter.stats().invalid_intervals, 2);
    assert!(reporter.register_series("after_close", []).is_err());
    assert!(reporter.create_thread_recorder().is_err());
    reporter.close(Some(Duration::ZERO)).unwrap();
}

#[test]
fn config_defaults_limits_and_preserves_explicit_settings() {
    let mut cfg = config().normalize().unwrap();
    assert_eq!((cfg.max_active_series, cfg.max_pending_batches), (2000, 10));
    assert_eq!(cfg.http.dial_timeout, Duration::from_secs(5));
    assert_eq!(cfg.http.request_timeout, Duration::from_secs(5));
    assert_eq!(cfg.spsc_ring_capacity, 16_384);
    assert_eq!(cfg.collector_poll_interval, Duration::from_micros(500));

    for bad_cap in [1, 3, 100, 1023] {
        let mut bad = config();
        bad.spsc_ring_capacity = bad_cap;
        assert!(bad.normalize().is_err(), "accepted bad capacity {bad_cap}");
    }

    cfg.max_active_series = 3;
    cfg.max_pending_batches = 1;
    cfg.http.dial_timeout = Duration::from_millis(15);
    cfg.http.request_timeout = Duration::from_secs(9);
    cfg.spsc_ring_capacity = 1024;
    cfg.collector_poll_interval = Duration::from_micros(100);
    cfg.worker_thread_init = Some(WorkerThreadInit::new(|_| {}));
    assert!(cfg.clone().normalize().unwrap() == cfg);
}

#[test]
fn rejects_invalid_destinations_and_header_controls() {
    for endpoint in [
        "",
        "missing.example",
        "ftp://host",
        "https://:443",
        "http://u:p@host",
        "http://host/path?token=1",
        "http://host/#frag",
        "http://host:99999",
        "http://host:",
        r"http://host/path\base",
        "http://[invalid]",
        "http://2001:db8::1/",
        "http://host:0",
        "http://@host",
        "http://host/a b",
        "http:host",
        "http:///elsewhere",
        "http://host/%ZZ",
        "http:/bad://elsewhere",
    ] {
        let mut cfg = config();
        cfg.http.endpoint = endpoint.into();
        assert!(cfg.normalize().is_err(), "{endpoint}");
    }
    for token in ["x\r\ny", "bad\0token", "bad\x7f"] {
        let mut cfg = config();
        cfg.http.bearer_token = token.into();
        assert!(cfg.normalize().is_err());
    }
    let mut cfg = config();
    cfg.http.endpoint = "https://[::1]:8080/prefix".into();
    assert!(cfg.normalize().is_ok());
    for scoped in ["http://[::1%25lo]:8080", "http://[fe80::1%25eth0]:8080"] {
        let mut cfg = config();
        cfg.http.endpoint = scoped.into();
        let error = Reporter::new(cfg).err().expect("scoped endpoint accepted");
        assert!(error.to_string().contains("IPv6 zone"), "{error}");
    }
}

#[test]
fn percentile_rows_match_the_expected_hdr_buckets() {
    use crate::accumulator::{Accumulator, SeriesKey};

    // Quadratic latency inputs exercise rank rounding and the 1 us floor.
    for (size, expected) in [
        (1, [1, 1, 1]),
        (5, [148, 595, 595]),
        (51, [23167, 89087, 92671]),
        (101, [92671, 364543, 364543]),
        (199, [364543, 1425407, 1441791]),
        (200, [364543, 1441791, 1458175]),
        (401, [1482751, 5832703, 5865471]),
    ] {
        let mut acc = Accumulator::new();
        for i in 0..size {
            acc.observe(i * i * 37);
        }
        let row = acc.row(SeriesKey::new("hot", Tags::default()), 60000);
        assert_eq!(
            [row.p50, row.p99, row.p995],
            expected,
            "{size} observations"
        );
    }
}

#[test]
fn window_limits_sorting_exact_totals_and_partial_loss() {
    use crate::ingress::{CollectorState, ObservationIngress, Phase};
    use crate::window::{StatsCounters, WindowManager};
    use std::sync::Arc;

    let stats = Arc::new(StatsCounters::default());
    let mut windows = WindowManager::new(3, stats.clone());
    let ingress = ObservationIngress::new(3, 128, stats);
    let mut collector = CollectorState::new();
    let record =
        |value, name: &str, tag: &str| ingress.report(value, name, ["", "", "", "", tag].into());
    assert!(collector
        .rotate(&ingress, 60000, &mut windows, false)
        .is_empty());
    record(8, "z", "a");
    let mut tag = String::from("z");
    record(9, "a", &tag);
    tag.replace_range(.., "a");
    record(0, "a", &tag);
    record(44, "excluded", "");
    record(45, "excluded", "");
    record(i64::MAX, "a", &tag);
    record(10, "a", &tag);
    collector.drain(&ingress, Phase::Recording, &mut windows);
    let state = ingress.snapshot_stats();
    assert_eq!(
        (
            state.active_series,
            state.accepted_observations,
            state.dropped_new_series
        ),
        (3, 5, 2)
    );
    assert_eq!((state.histogram_overflows, state.sum_overflows), (1, 1));
    let rows = collector.rotate(&ingress, 120000, &mut windows, true);
    assert_eq!(
        rows.iter()
            .map(|r| (r.key.metric_name.as_str(), r.key.tags[4].as_str()))
            .collect::<Vec<_>>(),
        [("a", "a"), ("a", "z"), ("z", "a")]
    );
    let r = &rows[0];
    assert_eq!(
        (
            r.count,
            r.sum,
            r.min,
            r.max,
            r.p50,
            r.histogram_overflow_count,
            r.timestamp_ms_utc
        ),
        (3, i64::MAX, 0, i64::MAX, 10, 1, 60000)
    );
    record(42, "excluded", "");
    collector.drain(&ingress, Phase::Recording, &mut windows);
    windows.discard();
    let state = ingress.snapshot_stats();
    assert_eq!(
        (
            state.active_series,
            state.accepted_observations,
            state.dropped_partial_window_observations
        ),
        (0, 6, 1)
    );
}

#[test]
fn tags_borrow_without_truncating_or_reordering_positions() {
    assert_eq!(Tags::from(["a", "", "c"]).0, ["a", "", "c", "", ""]);
    let all = ["1", "2", "3", "4", "5"];
    assert_eq!(Tags::try_from(&all[..]).unwrap(), Tags::from(all));
}
