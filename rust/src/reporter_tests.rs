use super::*;
use crate::contract_tests::config;
use crate::sender::tests::batch;
use crate::sender::{Abort, Batch, WriteError};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

fn collector_with_ring(ring_capacity: usize) -> Collector {
    let stats = Arc::new(StatsCounters::default());
    Collector::new(
        Arc::new(ObservationIngress::new(2000, ring_capacity, stats.clone())),
        Arc::new(Sender::new(10, stats.clone())),
        WindowManager::new(2000, stats),
        DEFAULT_COLLECTOR_POLL_INTERVAL,
    )
}

fn collector() -> Collector {
    collector_with_ring(DEFAULT_SPSC_RING_CAPACITY)
}

#[test]
fn warms_recovers_and_flushes_only_a_completed_minute_on_stop() {
    for (stop_at, sent) in [(359999, 0), (360000, 1)] {
        let mut c = collector();
        let q = c.ingress.clone();
        let record = |value| q.report(value, "request", Tags::default());
        record(10);
        c.rotate_at(60000, 120000); // Missed even the first boundary.
        record(10);
        assert_eq!(q.snapshot_stats(), ReporterStats::default());
        c.rotate_at(120000, 120000);
        record(20);
        assert_eq!(q.snapshot_stats().accepted_observations, 0);
        c.rotate_at(180000, 240000);
        record(5); // Waiting for recovery.
        c.drain();
        assert_eq!(q.snapshot_stats().dropped_partial_window_observations, 2);
        c.rotate_at(300000, 300000);
        record(30);
        // Check the two sides of the next boundary to millisecond precision.
        c.finish(360000, stop_at);
        let s = q.snapshot_stats();
        assert_eq!((s.pending_batches, s.pending_rows), (sent, sent));
        assert_eq!(s.accepted_observations, 2);
        assert_eq!(s.dropped_partial_window_observations, 3 - sent as u64);
        assert_eq!(s.active_series, 0);
    }
}

#[test]
fn blocked_collector_accounts_for_all_32_producers_at_capacity() {
    let mut c = collector_with_ring(1024);
    c.rotate_at(60000, 60000);
    let q = &c.ingress;
    thread::scope(|scope| {
        for _ in 0..32 {
            scope.spawn(|| {
                for _ in 0..10000 {
                    q.report(7, "hot", ["succ"].into());
                }
            });
        }
    });
    let before = q.snapshot_stats();
    assert_eq!(before.accepted_observations, 0);
    assert!(before.dropped_queue_full_observations > 0);
    c.drain();
    let rows = c.state.rotate(&c.ingress, 120000, &mut c.windows, true);
    let s = c.ingress.snapshot_stats();
    assert_eq!(
        s.accepted_observations + s.dropped_queue_full_observations,
        320000
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].count as u64, s.accepted_observations);
    assert_eq!(rows[0].sum, 7 * rows[0].count);
}

struct BlockingWriter {
    started: mpsc::Sender<()>,
    closed: Arc<AtomicBool>,
}

impl Drop for BlockingWriter {
    fn drop(&mut self) {
        self.closed.store(true, Ordering::Release);
    }
}

impl BatchWriter for BlockingWriter {
    async fn write(&mut self, _: &Batch, abort: &Abort) -> Result<(), WriteError> {
        self.started.send(()).unwrap();
        abort.wait().await;
        Err(WriteError::Cancelled)
    }
}

#[test]
fn first_close_budget_interrupts_delivery_and_joins_once() {
    let closed = Arc::new(AtomicBool::new(false));
    let (started, waiting) = mpsc::channel();
    let writer = BlockingWriter {
        started,
        closed: closed.clone(),
    };
    let cfg = config().normalize().unwrap();
    let reporter =
        Reporter::start_workers(&cfg, move || Ok(writer), thread::Builder::new()).unwrap();
    {
        let shutdown = reporter.shutdown.lock().unwrap();
        let sender = &shutdown.workers.as_ref().unwrap().sender;
        sender.enqueue(batch("in flight", 2));
        waiting.recv_timeout(Duration::from_secs(2)).unwrap();
        sender.enqueue(batch("queued", 1));
    }
    let start = Instant::now();
    reporter.report(1, "while writer blocked", []);
    let err = thread::scope(|scope| {
        scope.spawn(|| {
            for _ in 0..10000 {
                reporter.report(1, "racing", []);
            }
        });
        let closers: Vec<_> = (0..4)
            .map(|_| scope.spawn(|| reporter.close(Some(Duration::from_millis(20))).unwrap_err()))
            .collect();
        let errors: Vec<_> = closers.into_iter().map(|t| t.join().unwrap()).collect();
        assert!(errors.iter().all(|e| e == &errors[0]));
        errors[0].clone()
    });
    assert!(start.elapsed() < Duration::from_secs(2));
    assert!(closed.load(Ordering::Acquire));
    let msg = err.to_string();
    for detail in ["timed out", "cancel", "2 unsent batches"] {
        assert!(msg.contains(detail), "{msg}");
    }
    let s = reporter.stats();
    assert_eq!((s.pending_batches, s.pending_rows), (2, 3));
    assert_eq!(reporter.close(None), Err(err));
}

#[test]
fn drop_and_failed_rotation_start_close_the_sender() {
    let cfg = config().normalize().unwrap();
    for fail in [false, true] {
        let closed = Arc::new(AtomicBool::new(false));
        let writer = BlockingWriter {
            started: mpsc::channel().0,
            closed: closed.clone(),
        };
        let result = Reporter::start_workers(
            &cfg,
            move || Ok(writer),
            if fail {
                thread::Builder::new().stack_size(isize::MAX as usize)
            } else {
                thread::Builder::new()
            },
        );
        assert_eq!(result.is_err(), fail);
        drop(result);
        assert!(closed.load(Ordering::Acquire));
    }
}

#[test]
fn worker_thread_init_runs_for_both_collector_and_sender() {
    use crate::types::WorkerThreadInit;
    let collector_calls = Arc::new(AtomicUsize::new(0));
    let sender_calls = Arc::new(AtomicUsize::new(0));
    let c_clone = collector_calls.clone();
    let s_clone = sender_calls.clone();

    let mut cfg = config();
    cfg.worker_thread_init = Some(WorkerThreadInit::new(move |role| match role {
        WorkerRole::Collector => {
            c_clone.fetch_add(1, Ordering::Relaxed);
        }
        WorkerRole::Sender => {
            s_clone.fetch_add(1, Ordering::Relaxed);
        }
    }));
    let reporter = Reporter::new(cfg).unwrap();
    reporter.close(Some(Duration::from_secs(2))).unwrap();
    assert_eq!(collector_calls.load(Ordering::Relaxed), 1);
    assert_eq!(sender_calls.load(Ordering::Relaxed), 1);
}

#[test]
fn elapsed_deadline_fires_even_when_the_wall_clock_moves_back() {
    let c = collector();
    let ingress = c.ingress.clone();
    let worker =
        thread::spawn(move || c.run(60000, Instant::now() + Duration::from_millis(15), || 30000));
    let limit = Instant::now() + Duration::from_secs(2);
    while ingress.snapshot_stats().accepted_observations == 0 && Instant::now() < limit {
        ingress.report(10, "clock", Tags::default());
        thread::sleep(Duration::from_millis(1));
    }
    ingress.stop();
    worker.join().unwrap();
    assert!(ingress.snapshot_stats().accepted_observations > 0);
}

#[test]
fn early_deadline_before_boundary_does_not_flush_a_micro_window() {
    use std::sync::atomic::AtomicI64;

    let mut c = collector();
    let ingress = c.ingress.clone();
    // Open window [60_000, 120_000) and record one sample in it.
    c.rotate_at(60_000, 60_000);
    ingress.report(7, "win1", Tags::default());
    c.drain();

    // Deadline fires 1 ms before the nominal 120_000 wall-clock boundary, then wall clock
    // immediately crosses to 120_005. Must flush win1 once and wait ~60 s for 180_000,
    // NOT reschedule 120_000 1 ms later and flush a bogus micro-window.
    let calls = Arc::new(AtomicUsize::new(0));
    let wall_ms = Arc::new(AtomicI64::new(119_999));
    let calls_c = calls.clone();
    let wall_c = wall_ms.clone();
    let worker = thread::spawn(move || {
        c.run(
            120_000,
            Instant::now() + Duration::from_millis(5),
            move || {
                let n = calls_c.fetch_add(1, Ordering::Relaxed);
                if n == 0 {
                    119_999
                } else {
                    wall_c.load(Ordering::Relaxed)
                }
            },
        );
    });

    let limit = Instant::now() + Duration::from_secs(2);
    while ingress.snapshot_stats().pending_batches < 1 && Instant::now() < limit {
        thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(ingress.snapshot_stats().pending_batches, 1);

    // Advance wall clock past 120_000 and report into the new [120_000, 180_000) window.
    wall_ms.store(120_005, Ordering::Relaxed);
    ingress.report(11, "win2", Tags::default());
    thread::sleep(Duration::from_millis(30));

    // Must still have only 1 completed batch (win1); win2 must remain in the open window.
    assert_eq!(ingress.snapshot_stats().pending_batches, 1);
    ingress.stop();
    worker.join().unwrap();
    let s = ingress.snapshot_stats();
    assert_eq!(s.pending_batches, 1);
    assert_eq!(s.dropped_partial_window_observations, 1);
}

#[test]
fn close_cancels_a_real_in_flight_http_request() {
    use std::io::{BufRead, BufReader, Read};
    use std::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut cfg = config();
    cfg.http.endpoint = format!("http://{}", listener.local_addr().unwrap());
    cfg.http.request_timeout = Duration::from_secs(30);
    let reporter = Reporter::new(cfg).unwrap();
    reporter
        .shutdown
        .lock()
        .unwrap()
        .workers
        .as_ref()
        .unwrap()
        .sender
        .enqueue(batch("in-flight", 1));
    let (socket, _) = listener.accept().unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let mut request = BufReader::new(socket);
    let mut length = None;
    for line in request.by_ref().lines() {
        let line = line.unwrap();
        if line.is_empty() {
            break;
        }
        if let Some(raw) = line.to_ascii_lowercase().strip_prefix("content-length: ") {
            length = Some(raw.parse::<usize>().unwrap());
        }
    }
    request.read_exact(&mut vec![0; length.unwrap()]).unwrap();
    let start = Instant::now();
    let err = reporter.close(Some(Duration::from_millis(20))).unwrap_err();
    assert!(err.to_string().contains("1 unsent batch"));
    assert!(start.elapsed() < Duration::from_secs(2));
    assert_eq!(request.read(&mut [0; 1]).unwrap(), 0);
}

#[test]
fn metadata_keeps_utf8_and_rejects_invalid_app_env() {
    use std::ffi::OsString;
    assert_eq!(
        runtime_metadata(Ok("host".into()), Some("环境".into())).unwrap(),
        ("host".into(), "环境".into())
    );
    assert_eq!(
        runtime_metadata(Err(std::io::Error::other("no hostname")), None).unwrap(),
        (String::new(), String::new())
    );
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStringExt;
        let invalid = OsString::from_vec(vec![0xff]);
        assert!(runtime_metadata(Ok("host".into()), Some(invalid.clone())).is_err());
        assert_eq!(
            runtime_metadata(Ok(invalid), None).unwrap(),
            (String::new(), String::new())
        );
    }
}
