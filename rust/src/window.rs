use crate::accumulator::{Accumulator, MetricRow, SeriesKey};
use crate::types::ReporterStats;
use std::collections::{hash_map::Entry, HashMap};
use std::sync::{
    atomic::{AtomicI64, AtomicU64, Ordering::Relaxed},
    Arc, Mutex,
};
use std::time::SystemTime;

// All producers write here under saturation while the collector counts accepted values.
#[repr(align(128))]
#[derive(Default)]
struct QueueFullCounter(AtomicU64);

#[derive(Default)]
pub(crate) struct StatsCounters {
    queue_full: QueueFullCounter,
    pub accepted_observations: AtomicU64,
    pub dropped_partial_window_observations: AtomicU64,
    pub invalid_intervals: AtomicU64,
    pub dropped_new_series: AtomicU64,
    pub histogram_overflows: AtomicU64,
    pub sum_overflows: AtomicU64,
    pub active_series: AtomicI64,
    pub pending_batches: AtomicI64,
    pub pending_rows: AtomicI64,
    pub dropped_batches: AtomicU64,
    pub dropped_rows: AtomicU64,
    pub insert_attempts: AtomicU64,
    pub insert_failures: AtomicU64,
    pub insert_successes: AtomicU64,
    pub last_insert: Mutex<(Option<SystemTime>, String)>,
}

impl StatsCounters {
    pub fn drop_queue_full(&self) {
        self.queue_full.0.fetch_add(1, Relaxed);
    }

    pub fn snapshot(&self) -> ReporterStats {
        let (last_insert_success_at, last_insert_error) = self.last_insert.lock().unwrap().clone();
        ReporterStats {
            dropped_queue_full_observations: self.queue_full.0.load(Relaxed),
            accepted_observations: self.accepted_observations.load(Relaxed),
            dropped_partial_window_observations: self
                .dropped_partial_window_observations
                .load(Relaxed),
            invalid_intervals: self.invalid_intervals.load(Relaxed),
            dropped_new_series: self.dropped_new_series.load(Relaxed),
            // The pre-sized histogram accepts every clamped, nonnegative input.
            dropped_observations: 0,
            histogram_overflows: self.histogram_overflows.load(Relaxed),
            sum_overflows: self.sum_overflows.load(Relaxed),
            active_series: self.active_series.load(Relaxed),
            pending_batches: self.pending_batches.load(Relaxed),
            pending_rows: self.pending_rows.load(Relaxed),
            dropped_batches: self.dropped_batches.load(Relaxed),
            dropped_rows: self.dropped_rows.load(Relaxed),
            insert_attempts: self.insert_attempts.load(Relaxed),
            insert_failures: self.insert_failures.load(Relaxed),
            insert_successes: self.insert_successes.load(Relaxed),
            last_insert_success_at,
            last_insert_error,
        }
    }
}

pub(crate) struct WindowManager {
    limit: usize,
    stats: Arc<StatsCounters>,
    series: HashMap<SeriesKey, Accumulator>,
    timestamp_ms: i64,
}

impl WindowManager {
    pub fn new(limit: usize, stats: Arc<StatsCounters>) -> Self {
        Self {
            limit,
            stats,
            series: HashMap::new(),
            timestamp_ms: 0,
        }
    }

    pub fn record_series(&mut self, key: SeriesKey, values: &[i64]) {
        let full = self.series.len() == self.limit;
        let acc = match self.series.entry(key) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(_) if full => {
                self.stats
                    .dropped_new_series
                    .fetch_add(values.len() as u64, Relaxed);
                return;
            }
            Entry::Vacant(entry) => {
                self.stats.active_series.fetch_add(1, Relaxed);
                entry.insert(Accumulator::new())
            }
        };
        let mut histogram_overflows = 0;
        let mut sum_overflows = 0;
        for &value in values {
            let (histogram, sum) = acc.observe(value);
            histogram_overflows += u64::from(histogram);
            sum_overflows += u64::from(sum);
        }
        self.stats
            .accepted_observations
            .fetch_add(values.len() as u64, Relaxed);
        if histogram_overflows > 0 {
            self.stats
                .histogram_overflows
                .fetch_add(histogram_overflows, Relaxed);
        }
        if sum_overflows > 0 {
            self.stats.sum_overflows.fetch_add(sum_overflows, Relaxed);
        }
    }

    pub fn rotate(&mut self, boundary_ms: i64) -> Vec<MetricRow> {
        let previous = std::mem::replace(&mut self.timestamp_ms, boundary_ms);
        self.stats.active_series.store(0, Relaxed);
        let mut rows: Vec<_> = self
            .series
            .drain()
            .map(|(k, a)| a.row(k, previous))
            .collect();
        rows.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        rows
    }

    pub fn discard(&mut self) {
        let lost = self.series.drain().map(|(_, a)| a.count()).sum();
        self.stats
            .dropped_partial_window_observations
            .fetch_add(lost, Relaxed);
        self.stats.active_series.store(0, Relaxed);
    }
}
