use crate::types::ReporterStats;
use std::sync::{
    atomic::{AtomicI64, AtomicU64, Ordering::Relaxed},
    Mutex,
};
use std::time::SystemTime;

/// Shared collector and delivery counters. Call `ObservationIngress::snapshot_stats()`
/// for a complete `ReporterStats` snapshot including ring-local drops and invalid intervals.
#[derive(Default)]
pub(crate) struct StatsCounters {
    pub accepted_observations: AtomicU64,
    pub dropped_partial_window_observations: AtomicU64,
    pub invalid_intervals: AtomicU64,
    pub dropped_new_series: AtomicU64,
    pub dropped_observations: AtomicU64,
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
    /// Returns shared collector/delivery counters only (omits per-ring local counters).
    pub fn snapshot_shared(&self) -> ReporterStats {
        let (last_insert_success_at, last_insert_error) = self.last_insert.lock().unwrap().clone();
        ReporterStats {
            dropped_queue_full_observations: 0,
            accepted_observations: self.accepted_observations.load(Relaxed),
            dropped_partial_window_observations: self
                .dropped_partial_window_observations
                .load(Relaxed),
            invalid_intervals: self.invalid_intervals.load(Relaxed),
            dropped_new_series: self.dropped_new_series.load(Relaxed),
            dropped_observations: self.dropped_observations.load(Relaxed),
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
