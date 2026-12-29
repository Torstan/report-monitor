use crate::accumulator::{Accumulator, MetricRow, SeriesKey};
use crate::types::ReporterStats;
use std::sync::{
    atomic::{AtomicI64, AtomicU64, Ordering::Relaxed},
    Arc, Mutex,
};
use std::time::SystemTime;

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
    pub fn snapshot(&self) -> ReporterStats {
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

struct WindowSlot {
    acc: Accumulator,
    counted_dynamic: bool,
}

pub(crate) struct WindowManager {
    limit: usize,
    stats: Arc<StatsCounters>,
    slots: Vec<Option<WindowSlot>>,
    active_ids: Vec<u32>,
    dynamic_active_count: usize,
    timestamp_ms: i64,
}

impl WindowManager {
    pub fn new(limit: usize, stats: Arc<StatsCounters>) -> Self {
        Self {
            limit,
            stats,
            slots: Vec::with_capacity(limit.min(2048)),
            active_ids: Vec::with_capacity(limit.min(2048)),
            dynamic_active_count: 0,
            timestamp_ms: 0,
        }
    }

    pub fn mark_pinned(&mut self, series_id: u32) {
        if let Some(Some(entry)) = self.slots.get_mut(series_id as usize) {
            if entry.counted_dynamic {
                entry.counted_dynamic = false;
                self.dynamic_active_count -= 1;
            }
        }
    }

    pub fn record(&mut self, series_id: u32, value: i64, is_pinned: bool, pinned_reserved: usize) {
        let idx = series_id as usize;
        if idx >= self.slots.len() {
            self.slots.resize_with(idx + 1, || None);
        }
        let slot = &mut self.slots[idx];
        if slot.is_none() {
            let quota_full = if is_pinned {
                self.active_ids.len() >= self.limit
            } else {
                self.active_ids.len() >= self.limit
                    || self.dynamic_active_count + pinned_reserved >= self.limit
            };
            if quota_full {
                self.stats.dropped_new_series.fetch_add(1, Relaxed);
                return;
            }
            *slot = Some(WindowSlot {
                acc: Accumulator::new(),
                counted_dynamic: !is_pinned,
            });
            self.active_ids.push(series_id);
            if !is_pinned {
                self.dynamic_active_count += 1;
            }
            self.stats
                .active_series
                .store(self.active_ids.len() as i64, Relaxed);
        }
        let entry = slot.as_mut().expect("slot initialized above");
        let (histogram_overflow, sum_overflow) = entry.acc.observe(value);
        self.stats.accepted_observations.fetch_add(1, Relaxed);
        if histogram_overflow {
            self.stats.histogram_overflows.fetch_add(1, Relaxed);
        }
        if sum_overflow {
            self.stats.sum_overflows.fetch_add(1, Relaxed);
        }
    }

    pub fn rotate(
        &mut self,
        boundary_ms: i64,
        keys: &[SeriesKey],
        active_out: Option<&mut Vec<u32>>,
    ) -> Vec<MetricRow> {
        let previous = std::mem::replace(&mut self.timestamp_ms, boundary_ms);
        let mut rows = Vec::with_capacity(self.active_ids.len());
        for &id in &self.active_ids {
            let idx = id as usize;
            if let Some(entry) = self.slots.get_mut(idx).and_then(Option::take) {
                if let Some(key) = keys.get(idx) {
                    rows.push(entry.acc.row(key.clone(), previous));
                }
            }
        }
        if let Some(out) = active_out {
            out.clear();
            out.extend_from_slice(&self.active_ids);
        }
        self.active_ids.clear();
        self.dynamic_active_count = 0;
        self.stats.active_series.store(0, Relaxed);
        rows.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        rows
    }

    pub fn discard(&mut self) {
        let mut lost = 0u64;
        for &id in &self.active_ids {
            if let Some(entry) = self.slots.get_mut(id as usize).and_then(Option::take) {
                lost += entry.acc.count();
            }
        }
        self.active_ids.clear();
        self.dynamic_active_count = 0;
        self.stats
            .dropped_partial_window_observations
            .fetch_add(lost, Relaxed);
        self.stats.active_series.store(0, Relaxed);
    }
}
