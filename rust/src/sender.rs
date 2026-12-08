use crate::accumulator::MetricRow;
use crate::window::StatsCounters;
use rand::Rng;
use serde::Serialize;
use std::collections::VecDeque;
use std::sync::{
    atomic::{
        AtomicBool,
        Ordering::{Acquire, Relaxed, Release},
    },
    Arc, Mutex,
};
use std::time::{Duration, SystemTime};
use tokio::sync::Notify;

#[derive(Serialize)]
pub(crate) struct Batch {
    pub flush_id: String,
    pub rows: Vec<MetricRow>,
}

#[derive(Debug)]
pub(crate) enum WriteError {
    Retry(String),
    Permanent(String),
    Cancelled,
}

pub(crate) trait BatchWriter {
    async fn write(&mut self, batch: &Batch, abort: &Abort) -> Result<(), WriteError>;
    fn close(self) -> Result<(), String>
    where
        Self: Sized,
    {
        Ok(())
    }
}

// One sender waits at a time. Retain the cancellation across request headers,
// best-effort response draining and backoff, even when no future is waiting.
#[derive(Default)]
pub(crate) struct Abort {
    requested: AtomicBool,
    changed: Notify,
}

impl Abort {
    pub async fn wait(&self) {
        if !self.requested.load(Acquire) {
            self.changed.notified().await;
        }
    }
}

#[derive(Default)]
struct Queue {
    batches: VecDeque<Batch>,
    closed: bool,
}

pub(crate) struct Sender {
    queue: Mutex<Queue>,
    limit: usize,
    available: Notify,
    aborted: Abort,
    stats: Arc<StatsCounters>,
}

impl Sender {
    pub fn new(limit: usize, stats: Arc<StatsCounters>) -> Self {
        Self {
            queue: Mutex::default(),
            limit,
            available: Notify::new(),
            aborted: Abort::default(),
            stats,
        }
    }

    pub fn enqueue(&self, batch: Batch) {
        let mut q = self.queue.lock().unwrap();
        if q.batches.len() == self.limit {
            self.complete(&q.batches.pop_front().unwrap(), true);
        }
        self.stats.pending_batches.fetch_add(1, Relaxed);
        self.stats
            .pending_rows
            .fetch_add(batch.rows.len() as i64, Relaxed);
        q.batches.push_back(batch);
        drop(q);
        self.available.notify_one();
    }

    fn complete(&self, batch: &Batch, dropped: bool) {
        self.stats.pending_batches.fetch_sub(1, Relaxed);
        self.stats
            .pending_rows
            .fetch_sub(batch.rows.len() as i64, Relaxed);
        if dropped {
            self.stats.dropped_batches.fetch_add(1, Relaxed);
            self.stats
                .dropped_rows
                .fetch_add(batch.rows.len() as u64, Relaxed);
        }
    }

    pub fn close_queue(&self) {
        self.queue.lock().unwrap().closed = true;
        self.available.notify_one();
    }

    pub fn abort(&self) {
        self.aborted.requested.store(true, Release);
        self.aborted.changed.notify_one();
    }

    async fn next(&self) -> Option<Batch> {
        loop {
            {
                let mut q = self.queue.lock().unwrap();
                if let Some(batch) = q.batches.pop_front() {
                    return Some(batch);
                }
                if q.closed {
                    return None;
                }
            }
            self.available.notified().await;
        }
    }

    pub async fn run(&self, mut writer: impl BatchWriter) -> Result<(), String> {
        let result = self.deliver(&mut writer).await;
        match (result, writer.close()) {
            (Err(run), Err(close)) => Err(format!("{run}; {close}")),
            (run, Ok(())) => run,
            (_, close) => close,
        }
    }

    async fn deliver(&self, writer: &mut impl BatchWriter) -> Result<(), String> {
        while let Some(batch) = self.next().await {
            self.write_batch(writer, &batch).await?;
        }
        Ok(())
    }

    async fn write_batch(
        &self,
        writer: &mut impl BatchWriter,
        batch: &Batch,
    ) -> Result<(), String> {
        let mut last_failure = None;
        for attempt in 0..7 {
            if self.aborted.requested.load(Acquire) {
                break;
            }
            self.stats.insert_attempts.fetch_add(1, Relaxed);
            let (error, permanent) = match writer.write(batch, &self.aborted).await {
                Ok(()) => {
                    self.stats.insert_successes.fetch_add(1, Relaxed);
                    *self.stats.last_insert.lock().unwrap() =
                        (Some(SystemTime::now()), String::new());
                    self.complete(batch, false);
                    return Ok(());
                }
                Err(WriteError::Cancelled) => {
                    self.stats.insert_failures.fetch_add(1, Relaxed);
                    let detail = last_failure.get_or_insert_with(|| "write cancelled".to_owned());
                    self.stats.last_insert.lock().unwrap().1.clone_from(detail);
                    break;
                }
                Err(WriteError::Retry(e)) => (e, false),
                Err(WriteError::Permanent(e)) => (e, true),
            };
            self.stats.insert_failures.fetch_add(1, Relaxed);
            self.stats.last_insert.lock().unwrap().1.clone_from(&error);
            if permanent || attempt == 6 {
                self.complete(batch, true);
                return Ok(());
            }
            last_failure = Some(error);
            tokio::select! {
                biased;
                _ = self.aborted.wait() => break,
                _ = tokio::time::sleep(retry_delay(attempt)) => {}
            }
        }
        Err(match last_failure {
            Some(error) => format!("delivery cancelled: {error}"),
            None => "delivery cancelled".into(),
        })
    }
}

fn retry_delay(attempt: usize) -> Duration {
    let base = Duration::from_secs([1, 2, 4, 8, 16, 30][attempt]);
    base + Duration::from_nanos(rand::thread_rng().gen_range(0..=base.as_nanos() as u64 / 5))
}

#[cfg(test)]
#[path = "sender_tests.rs"]
pub(crate) mod tests;
