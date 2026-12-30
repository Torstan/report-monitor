use crate::http_writer::HttpWriter;
use crate::ingress::{CollectorState, ObservationIngress, Phase, RingProducer, Wake};
use crate::sender::{Batch, BatchWriter, Sender};
use crate::types::{
    CloseError, Config, Error, ReporterStats, SeriesHandle, Tags, WorkerRole, DEFAULT_TIMEOUT,
};
#[cfg(test)]
use crate::types::{DEFAULT_COLLECTOR_POLL_INTERVAL, DEFAULT_SPSC_RING_CAPACITY};
use crate::window::{StatsCounters, WindowManager};
use std::sync::{mpsc, Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use uuid::Uuid;

const MINUTE_MS: i64 = 60_000;
const MAX_EARLY_SLEW_MS: i64 = 1_000;

fn now_ms() -> i64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(elapsed) => elapsed.as_millis() as i64,
        Err(before) => -(before.duration().as_millis() as i64),
    }
}

fn next_minute(observed: i64) -> (i64, Instant) {
    let delay = MINUTE_MS - observed.rem_euclid(MINUTE_MS);
    (
        observed + delay,
        Instant::now() + Duration::from_millis(delay as u64),
    )
}

fn next_minute_after(boundary: i64, observed: i64) -> (i64, Instant) {
    let mut next = observed + (MINUTE_MS - observed.rem_euclid(MINUTE_MS));
    if next == boundary {
        next = boundary + MINUTE_MS;
    }
    let delay = (next - observed).min(MINUTE_MS + MAX_EARLY_SLEW_MS);
    (next, Instant::now() + Duration::from_millis(delay as u64))
}

fn runtime_metadata(
    hostname: std::io::Result<std::ffi::OsString>,
    app_env: Option<std::ffi::OsString>,
) -> Result<(String, String), Error> {
    let env = app_env
        .unwrap_or_default()
        .into_string()
        .map_err(|_| Error("APP_ENV must be valid UTF-8".into()))?;
    let host = hostname
        .and_then(|os| {
            os.into_string().map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "hostname is not valid UTF-8",
                )
            })
        })
        .unwrap_or_else(|e| {
            eprintln!("report-api: get hostname: {e}; using empty host");
            String::new()
        });
    Ok((host, env))
}

/// Single-thread-owned, lock-free recorder backed by a dedicated per-thread SPSC ring buffer.
///
/// `ThreadRecorder` is `Send` but `!Sync`, so Rust enforces single-thread hot-path ownership
/// at compile time. Dropping a `ThreadRecorder` retires its ring safely while the collector
/// drains remaining samples and folds counters.
pub struct ThreadRecorder {
    producer: RingProducer,
}

impl ThreadRecorder {
    /// Wait-free hot path: zero locks, zero heap allocations, zero syscalls, zero atomic RMWs.
    /// Accepts any nonnegative integer observation value (unit-agnostic).
    #[inline]
    pub fn record(&self, handle: SeriesHandle, value: i64) -> bool {
        self.producer.try_push(handle.id, value, 0)
    }
}

struct Collector {
    ingress: Arc<ObservationIngress>,
    state: CollectorState,
    phase: Phase,
    poll_interval: Duration,
    sender: Arc<Sender>,
    windows: WindowManager,
}

impl Collector {
    fn new(
        ingress: Arc<ObservationIngress>,
        sender: Arc<Sender>,
        windows: WindowManager,
        poll_interval: Duration,
    ) -> Self {
        Self {
            ingress,
            state: CollectorState::new(),
            phase: Phase::Warming,
            poll_interval,
            sender,
            windows,
        }
    }

    fn drain(&mut self) {
        self.state
            .drain(&self.ingress, self.phase, &mut self.windows);
    }

    fn run(mut self, mut boundary: i64, mut deadline: Instant, clock: impl Fn() -> i64) {
        loop {
            match self.ingress.wait_step(deadline, self.poll_interval) {
                Wake::Poll => self.drain(),
                Wake::Deadline => {
                    let observed = clock();
                    let next = next_minute_after(boundary, observed);
                    self.rotate_at(boundary, observed);
                    (boundary, deadline) = next;
                }
                Wake::Stop => {
                    self.finish(boundary, clock());
                    return;
                }
            }
        }
    }

    fn rotate_at(&mut self, boundary: i64, observed: i64) {
        if observed >= boundary + MINUTE_MS {
            self.drain();
            self.windows.discard();
            if self.phase != Phase::Warming {
                self.phase = Phase::Recovering;
            }
            return;
        }
        self.drain();
        let was_recording = self.phase == Phase::Recording;
        self.phase = Phase::Recording;
        let rows = self
            .state
            .rotate(&self.ingress, boundary, &mut self.windows, was_recording);
        if !rows.is_empty() {
            self.sender.enqueue(Batch {
                flush_id: Uuid::new_v4().to_string(),
                rows,
            });
        }
    }

    fn finish(&mut self, boundary: i64, observed: i64) {
        if observed >= boundary {
            self.rotate_at(boundary, observed);
        }
        self.drain();
        self.phase = Phase::Stopped;
        self.windows.discard();
        self.sender.close_queue();
    }
}

struct Workers {
    rotation: JoinHandle<()>,
    sender: Arc<Sender>,
    delivery: JoinHandle<Result<(), String>>,
    done: mpsc::Receiver<()>,
}

struct Shutdown {
    workers: Option<Workers>,
    result: Result<(), CloseError>,
}

/// Records observations in local UTC minute windows. Share one reporter per process with `Arc`.
pub struct Reporter {
    ingress: Arc<ObservationIngress>,
    shutdown: Mutex<Shutdown>,
}

impl Reporter {
    pub fn new(config: Config) -> Result<Self, Error> {
        let config = config.normalize()?;
        let (host, env) = runtime_metadata(hostname::get(), std::env::var_os("APP_ENV"))?;
        let http_cfg = config.clone();
        Self::start_workers(
            &config,
            move || HttpWriter::new(&http_cfg, host, env),
            thread::Builder::new().name("report-api-collector".into()),
        )
    }

    fn start_workers<W: BatchWriter>(
        config: &Config,
        make_writer: impl FnOnce() -> Result<W, Error> + Send + 'static,
        rotation_builder: thread::Builder,
    ) -> Result<Self, Error> {
        let stats = Arc::new(StatsCounters::default());
        let ingress = Arc::new(ObservationIngress::new(
            config.max_active_series,
            config.spsc_ring_capacity,
            stats.clone(),
        ));
        let sender = Arc::new(Sender::new(config.max_pending_batches, stats.clone()));
        let worker_queue = sender.clone();
        let sender_init = config.worker_thread_init.clone();
        let collector_init = config.worker_thread_init.clone();
        let (startup, ready) = mpsc::channel();
        let (finished, done) = mpsc::channel();
        let delivery = thread::Builder::new()
            .name("report-api-sender".into())
            .spawn(move || {
                if let Some(init) = sender_init {
                    init.invoke(WorkerRole::Sender);
                }
                let setup = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|e| Error(e.to_string()))
                    .and_then(|runtime| Ok((runtime, make_writer()?)));
                let (runtime, writer) = match setup {
                    Ok(pair) => pair,
                    Err(err) => {
                        let _ = startup.send(Err(err));
                        return Ok(());
                    }
                };
                let _ = startup.send(Ok(()));
                let result = runtime.block_on(worker_queue.run(writer));
                // An OS resolver already running on Tokio's blocking pool may finish later.
                runtime.shutdown_background();
                let _ = finished.send(());
                result
            })
            .map_err(|e| Error(format!("start sender: {e}")))?;

        if let Err(error) = ready
            .recv()
            .unwrap_or_else(|_| Err(Error("sender startup interrupted".into())))
        {
            let _ = delivery.join();
            return Err(error);
        }
        let collector = Collector::new(
            ingress.clone(),
            sender.clone(),
            WindowManager::new(config.max_active_series, stats),
            config.collector_poll_interval,
        );
        let (boundary, deadline) = next_minute(now_ms());
        let rotation = match rotation_builder.spawn(move || {
            if let Some(init) = collector_init {
                init.invoke(WorkerRole::Collector);
            }
            collector.run(boundary, deadline, now_ms);
        }) {
            Ok(thread) => thread,
            Err(e) => {
                sender.close_queue();
                let _ = delivery.join();
                return Err(Error(format!("start collector: {e}")));
            }
        };
        Ok(Self {
            ingress,
            shutdown: Mutex::new(Shutdown {
                workers: Some(Workers {
                    rotation,
                    sender,
                    delivery,
                    done,
                }),
                result: Ok(()),
            }),
        })
    }

    /// Cold-path registration for ultra-low-latency recording.
    /// Idempotent for identical `(metric_name, tags)`. Returned handles are `Copy` and thread-safe.
    pub fn register_series<'a>(
        &self,
        metric_name: &str,
        tags: impl Into<Tags<'a>>,
    ) -> Result<SeriesHandle, Error> {
        self.ingress.register_series(metric_name, tags.into())
    }

    /// Allocates and pre-faults a dedicated per-thread SPSC ring on the calling thread.
    pub fn create_thread_recorder(&self) -> Result<ThreadRecorder, Error> {
        Ok(ThreadRecorder {
            producer: self.ingress.attach_ring()?,
        })
    }

    /// Enqueues a nonnegative observation value and up to five positional tags via
    /// the calling thread's SPSC ring and thread-local key cache.
    pub fn report<'a>(&self, interval_us: i64, metric_name: &str, tags: impl Into<Tags<'a>>) {
        self.ingress.report(interval_us, metric_name, tags.into());
    }

    pub fn stats(&self) -> ReporterStats {
        self.ingress.snapshot_stats()
    }

    /// Stops admission and drains completed batches. The first caller sets the wait budget.
    pub fn close(&self, timeout: Option<Duration>) -> Result<(), CloseError> {
        let mut shutdown = self.shutdown.lock().unwrap();
        let Some(workers) = shutdown.workers.take() else {
            return shutdown.result.clone();
        };
        let start = Instant::now();
        self.ingress.stop();
        let mut errors = Vec::new();
        if workers.rotation.join().is_err() {
            errors.push("collector panicked".to_string());
            workers.sender.close_queue();
        }
        if let Some(budget) = timeout {
            if workers
                .done
                .recv_timeout(budget.saturating_sub(start.elapsed()))
                == Err(mpsc::RecvTimeoutError::Timeout)
            {
                errors.push("reporter close timed out".into());
                workers.sender.abort();
            }
        }
        match workers.delivery.join() {
            Ok(Ok(())) => {}
            Ok(Err(err)) => errors.push(err),
            Err(_) => errors.push("sender panicked".into()),
        }
        let pending = self.stats().pending_batches;
        if pending > 0 {
            let label = if pending == 1 { "batch" } else { "batches" };
            errors.push(format!("{pending} unsent {label}"));
        }
        if !errors.is_empty() {
            shutdown.result = Err(CloseError(errors.join("; ")));
        }
        shutdown.result.clone()
    }
}

impl Drop for Reporter {
    fn drop(&mut self) {
        let _ = self.close(Some(DEFAULT_TIMEOUT));
    }
}

#[cfg(test)]
#[path = "reporter_tests.rs"]
mod tests;
