use super::*;
use crate::accumulator::{Accumulator, SeriesKey};
use crate::Tags;
use std::sync::Arc;
use std::time::Instant;

pub(crate) fn batch(id: &str, rows: usize) -> Batch {
    let mut a = Accumulator::new();
    a.observe(7);
    Batch {
        flush_id: id.into(),
        rows: (0..rows)
            .map(|_| a.row(SeriesKey::new("hot", Tags::default()), 60000))
            .collect(),
    }
}

struct Writer {
    ids: Arc<Mutex<Vec<String>>>,
    block: Arc<Notify>,
    dropped: Arc<AtomicBool>,
}

impl Writer {
    fn new() -> Self {
        Self {
            ids: Default::default(),
            block: Default::default(),
            dropped: Default::default(),
        }
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        self.dropped.store(true, Release);
    }
}

impl BatchWriter for Writer {
    async fn write(&mut self, batch: &Batch, abort: &Abort) -> Result<(), WriteError> {
        let id = &batch.flush_id;
        self.ids.lock().unwrap().push(id.clone());
        match id.as_str() {
            "poison" => Err(WriteError::Retry("unavailable".into())),
            "blocked" => {
                tokio::select! { _ = self.block.notified() => Ok(()), _ = abort.wait() => Err(WriteError::Cancelled) }
            }
            "rejected" => Err(WriteError::Permanent("rejected".into())),
            _ => Ok(()),
        }
    }
}

#[tokio::test(start_paused = true)]
async fn retries_same_batch_seven_times_then_continues() {
    let stats = Arc::new(StatsCounters::default());
    let sender = Sender::new(4, stats.clone());
    sender.enqueue(batch("poison", 2));
    sender.enqueue(batch("rejected", 1));
    sender.enqueue(batch("healthy", 1));
    sender.close_queue();
    let writer = Writer::new();
    let ids = writer.ids.clone();
    let dropped = writer.dropped.clone();
    let start = tokio::time::Instant::now();
    sender.run(writer).await.unwrap();
    let elapsed = start.elapsed();
    assert!(elapsed >= Duration::from_secs(61) && elapsed <= Duration::from_secs(74));
    let mut expected = vec!["poison"; 7];
    expected.extend(["rejected", "healthy"]);
    assert_eq!(*ids.lock().unwrap(), expected);
    assert!(dropped.load(Acquire));
    let s = stats.snapshot_shared();
    assert_eq!(
        (s.insert_attempts, s.insert_failures, s.insert_successes),
        (9, 8, 1)
    );
    assert_eq!(
        (
            s.dropped_batches,
            s.dropped_rows,
            s.pending_batches,
            s.pending_rows
        ),
        (2, 3, 0, 0)
    );
    assert!(s.last_insert_success_at.is_some() && s.last_insert_error.is_empty());
}

#[tokio::test]
async fn eviction_spares_blocked_in_flight_and_keeps_newest() {
    for limit in [1, 2] {
        let stats = Arc::new(StatsCounters::default());
        let sender = Sender::new(limit, stats.clone());
        sender.enqueue(batch("blocked", 2));
        let writer = Writer::new();
        let release = writer.block.clone();
        let ids = writer.ids.clone();
        let drive = async {
            while ids.lock().unwrap().is_empty() {
                tokio::task::yield_now().await;
            }
            for i in 0..=limit {
                sender.enqueue(batch(&i.to_string(), 1));
            }
            let s = stats.snapshot_shared();
            assert_eq!(
                (s.pending_batches, s.pending_rows),
                (limit as i64 + 1, limit as i64 + 2)
            );
            assert_eq!((s.dropped_batches, s.dropped_rows), (1, 1));
            sender.close_queue();
            release.notify_one();
        };
        let (result, ()) = tokio::join!(sender.run(writer), drive);
        result.unwrap();
        let mut expected = vec!["blocked".to_owned()];
        expected.extend((1..=limit).map(|i| i.to_string()));
        assert_eq!(*ids.lock().unwrap(), expected);
    }
}

#[tokio::test]
async fn abort_preserves_pending_work_and_last_failure() {
    for id in ["blocked", "poison"] {
        let stats = Arc::new(StatsCounters::default());
        let sender = Sender::new(3, stats.clone());
        sender.enqueue(batch("rejected", 1));
        sender.enqueue(batch(id, 2));
        sender.enqueue(batch("queued", 1));
        let writer = Writer::new();
        let ids = writer.ids.clone();
        let dropped = writer.dropped.clone();
        let start = Instant::now();
        let abort = async {
            while ids.lock().unwrap().len() < 2 {
                tokio::task::yield_now().await;
            }
            sender.close_queue();
            sender.abort();
        };
        let (err, ()) = tokio::join!(sender.run(writer), abort);
        let err = err.unwrap_err();
        assert!(err.contains("cancel"), "{err}");
        assert!(start.elapsed() < Duration::from_secs(1));
        let detail = if id == "poison" {
            "unavailable"
        } else {
            "write cancelled"
        };
        assert!(err.contains(detail), "{err}");
        assert_eq!(stats.snapshot_shared().last_insert_error, detail);
        let s = stats.snapshot_shared();
        assert_eq!(
            (s.pending_batches, s.pending_rows, s.dropped_batches),
            (2, 3, 1)
        );
        assert_eq!(*ids.lock().unwrap(), ["rejected", id]);
        assert!(dropped.load(Acquire));
    }
}

#[test]
fn retry_jitter_stays_in_the_six_backoff_ranges() {
    for (attempt, seconds) in [1, 2, 4, 8, 16, 30].into_iter().enumerate() {
        let base = Duration::from_secs(seconds);
        for _ in 0..16 {
            let delay = retry_delay(attempt);
            assert!((base..=base + base / 5).contains(&delay));
        }
    }
}
