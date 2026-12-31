use super::*;
use crate::contract_tests::config;
use crate::sender::tests::batch;
use crate::sender::{Abort, Batch, WriteError};
use crate::types::{DEFAULT_COLLECTOR_POLL_INTERVAL, DEFAULT_SPSC_RING_CAPACITY};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};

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
    reporter.enqueue_for_test(batch("in flight", 2));
    waiting.recv_timeout(Duration::from_secs(2)).unwrap();
    reporter.enqueue_for_test(batch("queued", 1));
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
    let stats = Arc::new(StatsCounters::default());
    let ingress = Arc::new(ObservationIngress::new(
        2000,
        DEFAULT_SPSC_RING_CAPACITY,
        stats.clone(),
    ));
    let (collector, _) = Collector::new(ingress.clone(), 0);
    let sender = Arc::new(Sender::new(10, stats));
    let worker_ingress = ingress.clone();
    let worker = thread::spawn(move || {
        run_rotation(
            worker_ingress,
            collector,
            sender,
            DEFAULT_COLLECTOR_POLL_INTERVAL,
            Instant::now() + Duration::from_millis(15),
            || 30_000,
        );
    });
    let limit = Instant::now() + Duration::from_secs(2);
    while ingress.snapshot_stats().accepted_observations == 0 && Instant::now() < limit {
        ingress.report(10, "clock", Tags::default());
        thread::sleep(Duration::from_millis(1));
    }
    ingress.stop();
    worker.join().unwrap();
    assert!(ingress.snapshot_stats().accepted_observations > 0);
}

struct RecordingWriter {
    batches: Arc<Mutex<Vec<(String, usize)>>>,
}

impl BatchWriter for RecordingWriter {
    async fn write(&mut self, batch: &Batch, _: &Abort) -> Result<(), WriteError> {
        self.batches
            .lock()
            .unwrap()
            .push((batch.flush_id.clone(), batch.rows.len()));
        Ok(())
    }
}

#[tokio::test]
async fn run_rotation_enqueues_final_boundary_batch_and_closes_sender_on_stop() {
    let stats = Arc::new(StatsCounters::default());
    let ingress = Arc::new(ObservationIngress::new(
        16,
        DEFAULT_SPSC_RING_CAPACITY,
        stats.clone(),
    ));
    let (collector, _) = Collector::new(ingress.clone(), 59_990);
    let sender = Arc::new(Sender::new(4, stats));
    let clock = Arc::new(AtomicI64::new(60_000));

    let rot_ingress = ingress.clone();
    let rot_sender = sender.clone();
    let rot_clock = clock.clone();
    let worker = thread::spawn(move || {
        run_rotation(
            rot_ingress,
            collector,
            rot_sender,
            Duration::from_millis(1),
            Instant::now() + Duration::from_millis(10),
            move || rot_clock.load(Ordering::Acquire),
        );
    });

    // Wait for [60_000, 120_000) to open and accept a sample.
    let limit = Instant::now() + Duration::from_secs(2);
    while ingress.snapshot_stats().accepted_observations == 0 {
        assert!(
            Instant::now() < limit,
            "collector did not open recording window"
        );
        ingress.report(42, "stop_flush", Tags::default());
        thread::sleep(Duration::from_millis(1));
    }

    // Stop exactly at the 120_000 boundary: run_rotation must enqueue the batch and close the queue.
    clock.store(120_000, Ordering::Release);
    ingress.stop();
    worker.join().unwrap();

    let batches = Arc::new(Mutex::new(Vec::new()));
    let writer = RecordingWriter {
        batches: batches.clone(),
    };
    tokio::time::timeout(Duration::from_secs(2), sender.run(writer))
        .await
        .expect("sender queue must close on stop")
        .unwrap();
    let written = batches.lock().unwrap();
    assert_eq!(written.len(), 1);
    assert!(Uuid::parse_str(&written[0].0).is_ok());
    assert_eq!(written[0].1, 1);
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
    reporter.enqueue_for_test(batch("in-flight", 1));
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
