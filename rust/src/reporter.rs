use crate::http_writer::HttpWriter;
use crate::ingress::{Buffers, ObservationIngress, Phase, Wake};
use crate::sender::{Batch, BatchWriter, Sender};
use crate::types::{CloseError, Config, Error, ReporterStats, Tags, DEFAULT_TIMEOUT};
use crate::window::{StatsCounters, WindowManager};
use std::sync::{mpsc, Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use uuid::Uuid;

const MINUTE_MS: i64 = 60_000;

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

struct Collector {
    ingress: Arc<ObservationIngress>,
    buffers: Buffers,
    sender: Arc<Sender>,
    windows: WindowManager,
}

impl Collector {
    fn new(ingress: Arc<ObservationIngress>, sender: Arc<Sender>, windows: WindowManager) -> Self {
        Self {
            ingress,
            buffers: Buffers::new(),
            sender,
            windows,
        }
    }

    fn run(mut self, mut boundary: i64, mut deadline: Instant, clock: impl Fn() -> i64) {
        loop {
            match self.ingress.wait(deadline) {
                Wake::Input => self.buffers.drain(&self.ingress, &mut self.windows),
                Wake::Deadline => {
                    let observed = clock();
                    let next = next_minute(observed);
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

    fn cut(&mut self, phase: Phase) {
        self.buffers.cut(&self.ingress, phase, &mut self.windows);
    }

    fn rotate_at(&mut self, boundary: i64, observed: i64) {
        if observed >= boundary + MINUTE_MS {
            self.cut(Phase::Recovering);
            self.windows.discard();
            return;
        }
        self.cut(Phase::Recording);
        let rows = self.windows.rotate(boundary);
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
        self.cut(Phase::Stopped);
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

/// Records latency in local UTC minute windows. Share one reporter per process with `Arc`.
pub struct Reporter {
    ingress: Arc<ObservationIngress>,
    shutdown: Mutex<Shutdown>,
}

impl Reporter {
    pub fn new(config: Config) -> Result<Self, Error> {
        let config = config.normalize()?;
        let (host, env) = runtime_metadata(hostname::get(), std::env::var_os("APP_ENV"))?;
        let series = config.max_active_series;
        let pending = config.max_pending_batches;
        Self::start_workers(
            series,
            pending,
            move || HttpWriter::new(&config, host, env),
            thread::Builder::new().name("report-api-collector".into()),
        )
    }

    fn start_workers<W: BatchWriter>(
        series: usize,
        pending: usize,
        make_writer: impl FnOnce() -> Result<W, Error> + Send + 'static,
        rotation_builder: thread::Builder,
    ) -> Result<Self, Error> {
        let stats = Arc::new(StatsCounters::default());
        let ingress = Arc::new(ObservationIngress::new(stats.clone()));
        let sender = Arc::new(Sender::new(pending, stats.clone()));
        let worker_queue = sender.clone();
        let (startup, ready) = mpsc::channel();
        let (finished, done) = mpsc::channel();
        let delivery = thread::Builder::new()
            .name("report-api-sender".into())
            .spawn(move || {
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
            WindowManager::new(series, stats),
        );
        let (boundary, deadline) = next_minute(now_ms());
        let rotation =
            match rotation_builder.spawn(move || collector.run(boundary, deadline, now_ms)) {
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

    /// Enqueues an individual latency in microseconds and up to five positional tags.
    pub fn report<'a>(&self, interval_us: i64, metric_name: &str, tags: impl Into<Tags<'a>>) {
        self.ingress.report(interval_us, metric_name, tags.into());
    }

    pub fn stats(&self) -> ReporterStats {
        self.ingress.stats.snapshot()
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
