use crate::accumulator::{Accumulator, MetricRow, SeriesKey};
use crate::ingress::{ObservationIngress, SpscRing, PINNED_GENERATION};
use crate::stats::StatsCounters;
use std::sync::{atomic::Ordering::Relaxed, Arc};
use std::time::Duration;

const FLAG_ALLOCATED: u8 = 1;
const FLAG_PINNED: u8 = 2;
const FLAG_INACTIVE_ONCE: u8 = 4;
const FLAG_ACTIVE: u8 = 8;
const FLAG_STATE_MASK: u8 = FLAG_ALLOCATED | FLAG_PINNED;

const MINUTE_MS: i64 = 60_000;
const MAX_EARLY_SLEW_MS: i64 = 1_000;

fn next_minute_ms(observed_ms: i64) -> i64 {
    observed_ms + (MINUTE_MS - observed_ms.rem_euclid(MINUTE_MS))
}

fn next_boundary_after(boundary_ms: i64, observed_ms: i64) -> (i64, u64) {
    // If the steady timer fired slightly before wall time crossed `boundary_ms`,
    // advance past `boundary_ms` to avoid scheduling an immediate micro-window.
    let mut next = next_minute_ms(observed_ms);
    if next == boundary_ms {
        next = boundary_ms + MINUTE_MS;
    }
    let wait_ms = (next - observed_ms).min(MINUTE_MS + MAX_EARLY_SLEW_MS) as u64;
    (next, wait_ms)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Warming,
    Recording,
    Recovering,
    Stopped,
}

struct WindowSlot {
    acc: Accumulator,
    counted_dynamic: bool,
}

/// Collector-exclusive state kept disjoint from `rings` so `drain` borrows both
/// without cloning or dropping `Arc<SpscRing>` on every poll cycle.
/// Cold `keys` live in a separate SoA `Vec` to keep hot `drain` lines dense in L1.
struct CollectorCore {
    limit: usize,
    stats: Arc<StatsCounters>,
    phase: Phase,
    timestamp_ms: i64,
    next_boundary_ms: i64,
    registry_version: u64,
    pinned_count: usize,
    generations: Vec<u32>,
    flags: Vec<u8>,
    slots: Vec<Option<WindowSlot>>,
    active_ids: Vec<u32>,
    dynamic_active_count: usize,
    keys: Vec<SeriesKey>,
}

impl CollectorCore {
    fn new(limit: usize, stats: Arc<StatsCounters>, next_boundary_ms: i64) -> Self {
        let initial = limit.min(2048);
        Self {
            limit,
            stats,
            phase: Phase::Warming,
            timestamp_ms: 0,
            next_boundary_ms,
            registry_version: 0,
            pinned_count: 0,
            generations: Vec::with_capacity(initial),
            flags: Vec::with_capacity(initial),
            slots: Vec::with_capacity(initial),
            active_ids: Vec::with_capacity(initial),
            dynamic_active_count: 0,
            keys: Vec::with_capacity(initial),
        }
    }

    fn sync_meta(&mut self, ingress: &ObservationIngress) {
        ingress.sync_registry_if_changed(&mut self.registry_version, |slots, pinned_count| {
            let n = slots.len();
            if self.keys.len() < n {
                self.keys.resize_with(n, SeriesKey::default);
                self.generations.resize(n, 0);
                self.flags.resize(n, 0);
            }
            for (i, slot) in slots.iter().enumerate() {
                let state_flags = (u8::from(slot.allocated) * FLAG_ALLOCATED)
                    | (u8::from(slot.pinned) * FLAG_PINNED);
                let old_state = self.flags[i] & FLAG_STATE_MASK;
                if self.generations[i] != slot.generation || old_state != state_flags {
                    if slot.allocated {
                        self.keys[i] = slot.key.clone();
                    } else {
                        self.keys[i] = SeriesKey::default();
                    }
                    if slot.pinned && (old_state & FLAG_PINNED) == 0 {
                        if let Some(Some(entry)) = self.slots.get_mut(i) {
                            if entry.counted_dynamic {
                                entry.counted_dynamic = false;
                                self.dynamic_active_count -= 1;
                            }
                        }
                    }
                    self.generations[i] = slot.generation;
                    self.flags[i] = state_flags;
                }
            }
            self.pinned_count = pinned_count;
        });
    }

    #[inline]
    fn matches_sample(&self, series_id: u32, generation: u32) -> bool {
        let idx = series_id as usize;
        if idx >= self.flags.len() {
            return false;
        }
        let f = self.flags[idx];
        if generation == PINNED_GENERATION {
            (f & FLAG_PINNED) != 0
        } else {
            (f & FLAG_ALLOCATED) != 0 && self.generations[idx] == generation
        }
    }

    #[inline]
    fn record_sample(
        &mut self,
        ingress: &ObservationIngress,
        series_id: u32,
        generation: u32,
        value: i64,
    ) {
        if !self.matches_sample(series_id, generation) {
            self.sync_meta(ingress);
        }
        if !self.matches_sample(series_id, generation) {
            if generation != PINNED_GENERATION {
                self.stats.dropped_observations.fetch_add(1, Relaxed);
            }
            return;
        }

        let idx = series_id as usize;
        let is_pinned = (self.flags[idx] & FLAG_PINNED) != 0;
        if idx >= self.slots.len() {
            self.slots.resize_with(idx + 1, || None);
        }
        let slot = &mut self.slots[idx];
        if slot.is_none() {
            let quota_full = if is_pinned {
                self.active_ids.len() >= self.limit
            } else {
                self.active_ids.len() >= self.limit
                    || self.dynamic_active_count + self.pinned_count >= self.limit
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

    fn reclaim_inactive_dynamic(&mut self, ingress: &ObservationIngress) {
        let has_dynamic = self
            .flags
            .iter()
            .any(|&f| (f & FLAG_ALLOCATED) != 0 && (f & FLAG_PINNED) == 0);
        if !has_dynamic {
            return;
        }
        for &id in &self.active_ids {
            if let Some(flag) = self.flags.get_mut(id as usize) {
                *flag = (*flag & !FLAG_INACTIVE_ONCE) | FLAG_ACTIVE;
            }
        }
        // Two-rotation grace period: mark inactive dynamic slots once on their first
        // inactive recording rotation, and reclaim only after a second consecutive
        // inactive recording rotation. This prevents reclaiming warm-up keys or keys
        // registered concurrently between drain() and rotate_window().
        let mut to_reclaim = Vec::new();
        for (i, flag) in self.flags.iter_mut().enumerate() {
            let active = (*flag & FLAG_ACTIVE) != 0;
            *flag &= !FLAG_ACTIVE;
            if (*flag & FLAG_ALLOCATED) != 0 && (*flag & FLAG_PINNED) == 0 && !active {
                if (*flag & FLAG_INACTIVE_ONCE) != 0 {
                    to_reclaim.push(i);
                } else {
                    *flag |= FLAG_INACTIVE_ONCE;
                }
            }
        }
        if to_reclaim.is_empty() {
            return;
        }
        if ingress.reclaim_dynamic_ids(&to_reclaim) {
            self.sync_meta(ingress);
        }
    }

    fn rotate_window(&mut self, ingress: &ObservationIngress, boundary_ms: i64) -> Vec<MetricRow> {
        let was_recording = self.phase == Phase::Recording;
        self.phase = Phase::Recording;
        self.sync_meta(ingress);

        let previous = std::mem::replace(&mut self.timestamp_ms, boundary_ms);
        let mut rows = Vec::with_capacity(self.active_ids.len());
        for &id in &self.active_ids {
            let idx = id as usize;
            if let Some(entry) = self.slots.get_mut(idx).and_then(Option::take) {
                if let Some(key) = self.keys.get(idx) {
                    rows.push(entry.acc.row(key.clone(), previous));
                }
            }
        }
        self.dynamic_active_count = 0;
        self.stats.active_series.store(0, Relaxed);
        if was_recording {
            self.reclaim_inactive_dynamic(ingress);
        }
        self.active_ids.clear();
        rows.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        rows
    }

    fn discard_window(&mut self) {
        let mut lost = 0u64;
        for &id in &self.active_ids {
            let idx = id as usize;
            if let Some(entry) = self.slots.get_mut(idx).and_then(Option::take) {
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

    fn miss_window(&mut self) {
        self.discard_window();
        // Missed/recovering windows drop samples without per-series activity tracking,
        // breaking any consecutive-inactive-recording streak.
        for flag in &mut self.flags {
            *flag &= !FLAG_INACTIVE_ONCE;
        }
        if self.phase != Phase::Warming {
            self.phase = Phase::Recovering;
        }
    }
}

/// Single-consumer collector owning active rings, per-series metadata mirror,
/// active UTC window accumulators, phase state machine, and dynamic ID reclamation.
pub(crate) struct Collector {
    ingress: Arc<ObservationIngress>,
    rings: Vec<Arc<SpscRing>>,
    core: CollectorCore,
}

impl Collector {
    pub fn new(ingress: Arc<ObservationIngress>, now_ms: i64) -> (Self, Duration) {
        let limit = ingress.max_active_series();
        let stats = ingress.stats().clone();
        let next_boundary_ms = next_minute_ms(now_ms);
        let initial_wait = Duration::from_millis((next_boundary_ms - now_ms) as u64);
        (
            Self {
                ingress,
                rings: Vec::new(),
                core: CollectorCore::new(limit, stats, next_boundary_ms),
            },
            initial_wait,
        )
    }

    pub fn drain(&mut self) {
        self.ingress.take_pending_rings(&mut self.rings);
        self.core.sync_meta(&self.ingress);

        let phase = self.core.phase;
        let mut recovering_dropped = 0u64;
        let mut i = 0;
        while i < self.rings.len() {
            let retired_and_empty = {
                let ring = &self.rings[i];
                let core = &mut self.core;
                let ingress = &self.ingress;
                match phase {
                    Phase::Recording => {
                        ring.drain(|series_id, generation, value| {
                            core.record_sample(ingress, series_id, generation, value);
                        });
                    }
                    Phase::Recovering => {
                        recovering_dropped += ring.drain(|_, _, _| {}) as u64;
                    }
                    Phase::Warming | Phase::Stopped => {
                        ring.drain(|_, _, _| {});
                    }
                }
                ring.retired() && ring.empty()
            };

            if retired_and_empty {
                let ring = self.rings.swap_remove(i);
                self.ingress.retire_drained_ring(&ring);
            } else {
                i += 1;
            }
        }

        if recovering_dropped > 0 {
            self.core
                .stats
                .dropped_partial_window_observations
                .fetch_add(recovering_dropped, Relaxed);
        }
    }

    fn step_boundary(&mut self, boundary_ms: i64, observed_ms: i64) -> Vec<MetricRow> {
        self.drain();
        if observed_ms >= boundary_ms + MINUTE_MS {
            self.core.miss_window();
            Vec::new()
        } else {
            self.core.rotate_window(&self.ingress, boundary_ms)
        }
    }

    pub fn on_deadline(&mut self, observed_ms: i64) -> (Vec<MetricRow>, Duration) {
        let boundary = self.core.next_boundary_ms;
        let (next_boundary, wait_ms) = next_boundary_after(boundary, observed_ms);
        self.core.next_boundary_ms = next_boundary;
        let rows = self.step_boundary(boundary, observed_ms);
        (rows, Duration::from_millis(wait_ms))
    }

    pub fn finish(&mut self, observed_ms: i64) -> Vec<MetricRow> {
        let rows = if self.core.phase != Phase::Stopped && observed_ms >= self.core.next_boundary_ms
        {
            self.step_boundary(self.core.next_boundary_ms, observed_ms)
        } else {
            Vec::new()
        };
        self.drain();
        self.core.phase = Phase::Stopped;
        self.core.discard_window();
        rows
    }

    // Used by benches/reporter_bench.rs via #[path] to benchmark real Collector recording.
    #[allow(dead_code)]
    #[inline]
    pub fn record_direct(&mut self, series_id: u32, generation: u32, value: i64) {
        self.core
            .record_sample(&self.ingress, series_id, generation, value);
    }
}

#[cfg(test)]
#[path = "collector_tests.rs"]
mod tests;
