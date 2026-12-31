use rand::{rngs::StdRng, Rng, SeedableRng};
use report_api::{Config, HttpConfig, Reporter};
use std::{
    sync::Arc,
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

// Cargo benchmark targets are separate crates. Compile the private collector implementation
// here to time its recording and rotation directly without exposing a synthetic clock or flush.
#[allow(dead_code)]
#[path = "../src/accumulator.rs"]
mod accumulator;
#[allow(dead_code, unused_imports)]
#[path = "../src/collector.rs"]
mod collector;
#[allow(dead_code)]
#[path = "../src/ingress.rs"]
mod ingress;
#[allow(dead_code)]
#[path = "../src/stats.rs"]
mod stats;
#[allow(dead_code)]
#[path = "../src/types.rs"]
mod types;

const SERIES: usize = 2000;
const CALLS: u64 = 500_000;

fn measurement(name: &str, elapsed: Duration, operations: u64, accepted: u64, drops: u64) {
    println!(
        "{name}: {:.1} ns/op {:.0} accepted/s {:.5} drops/op",
        elapsed.as_nanos() as f64 / operations as f64,
        accepted as f64 / elapsed.as_secs_f64(),
        drops as f64 / operations as f64
    );
}

fn report_workloads(keys: &[String]) {
    let reporter = Reporter::new(Config {
        namespace: "benchmark".into(),
        service_name: "rust".into(),
        http: HttpConfig {
            endpoint: "http://127.0.0.1:1".into(),
            ..Default::default()
        },
        ..Default::default()
    })
    .unwrap();
    let handles: Vec<_> = keys
        .iter()
        .map(|k| reporter.register_series(k, ["succ"]).unwrap())
        .collect();
    // Seed exactly once in a fresh UTC minute. Wait for every observation to be
    // recorded: the collector can admit the last key before updating its count.
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let next = Duration::from_secs((now.as_secs() / 60 + 1) * 60);
    thread::sleep(next - now + Duration::from_secs(1));
    for key in keys {
        reporter.report(10, key, ["succ"]);
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    while reporter.stats().accepted_observations < keys.len() as u64 {
        assert!(
            Instant::now() < deadline,
            "seed calls did not drain: {:?}",
            reporter.stats()
        );
        thread::yield_now();
    }
    for use_handle in [false, true] {
        for name in ["single", "uniform", "hot90"] {
            let label = if use_handle {
                format!("handle_{name}")
            } else {
                name.to_string()
            };
            let before = reporter.stats();
            let start = Instant::now();
            thread::scope(|scope| {
                for worker in 0..20 {
                    let reporter = &reporter;
                    let handles = &handles;
                    scope.spawn(move || {
                        let recorder = if use_handle {
                            Some(reporter.create_thread_recorder().unwrap())
                        } else {
                            None
                        };
                        let mut rng = StdRng::seed_from_u64(worker);
                        for _ in 0..CALLS / 20 {
                            let i =
                                if name == "uniform" || (name == "hot90" && rng.gen_ratio(1, 10)) {
                                    rng.gen_range(0..keys.len())
                                } else {
                                    0
                                };
                            if let Some(rec) = recorder.as_ref() {
                                rec.record(handles[i], 10);
                            } else {
                                reporter.report(10, &keys[i], ["succ"]);
                            }
                        }
                    });
                }
            });
            loop {
                let after = reporter.stats();
                let accepted = after.accepted_observations - before.accepted_observations;
                let drops =
                    after.dropped_queue_full_observations - before.dropped_queue_full_observations;
                if accepted + drops == CALLS {
                    measurement(&label, start.elapsed(), CALLS, accepted, drops);
                    break;
                }
                assert!(
                    start.elapsed() < Duration::from_secs(15),
                    "{label}: {accepted} accepted + {drops} dropped for {CALLS} calls (before {before:?}, after {after:?})"
                );
                thread::yield_now();
            }
        }
    }
    reporter.close(Some(Duration::from_secs(5))).unwrap();
}

fn window_workloads(keys: &[String]) {
    let stats = Arc::new(stats::StatsCounters::default());
    let ingress = Arc::new(ingress::ObservationIngress::new(
        SERIES,
        types::DEFAULT_SPSC_RING_CAPACITY,
        stats.clone(),
    ));
    let handles: Vec<_> = keys
        .iter()
        .map(|k| ingress.register_series(k, ["succ"].into()).unwrap())
        .collect();
    let (mut coll, _) = collector::Collector::new(ingress, 0);
    let _ = coll.on_deadline(60_000);
    for h in &handles {
        coll.record_direct(h.id, ingress::PINNED_GENERATION, 10);
    }
    let start = Instant::now();
    for i in 0..CALLS {
        coll.record_direct(
            handles[i as usize % SERIES].id,
            ingress::PINNED_GENERATION,
            10,
        );
    }
    let accepted = stats.snapshot_shared().accepted_observations - SERIES as u64;
    assert_eq!(accepted, CALLS);
    measurement("active_series_2000", start.elapsed(), CALLS, accepted, 0);

    let _ = coll.on_deadline(120_000);
    let start = Instant::now();
    let rotations = 12;
    let mut samples = 0;
    for cut in 0..rotations {
        for h in &handles {
            coll.record_direct(h.id, ingress::PINNED_GENERATION, 10);
        }
        let (rows, _) = coll.on_deadline((cut as i64 + 3) * 60_000);
        assert_eq!(rows.len(), SERIES);
        samples += rows.iter().map(|r| r.count as u64).sum::<u64>();
    }
    assert_eq!(samples, rotations * SERIES as u64);
    measurement(
        "window_rotation_2000_series",
        start.elapsed(),
        rotations,
        samples,
        0,
    );
}

fn main() {
    let keys: Vec<_> = (0..SERIES).map(|i| format!("metric_{i}")).collect();
    report_workloads(&keys);
    window_workloads(&keys);
}
