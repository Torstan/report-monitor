use crate::accumulator::SeriesKey;
use crate::stats::StatsCounters;
use crate::types::{Error, ReporterStats, SeriesHandle, Tags};
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::sync::{
    atomic::{
        AtomicBool, AtomicI64, AtomicU64,
        Ordering::{Acquire, Relaxed, Release},
    },
    Arc, Condvar, Mutex,
};
use std::time::{Duration, Instant};

static NEXT_INGRESS_ID: AtomicU64 = AtomicU64::new(1);

pub(crate) enum Wake {
    Poll,
    Deadline,
    Stop,
}

pub(crate) const PINNED_GENERATION: u32 = 0;

#[repr(C, align(16))]
struct SampleSlot {
    // High 32 bits: generation (PINNED_GENERATION = pinned SeriesHandle; >0 = dynamic Report()).
    // Low 32 bits: series_id.
    meta: AtomicU64,
    value: AtomicI64,
}

const _: () = assert!(std::mem::size_of::<SampleSlot>() == 16);

// 256-byte separation prevents adjacent-line hardware prefetcher false sharing
// on both Apple Silicon (2x128B) and x86-64 (2x64B).
#[repr(align(256))]
struct ProducerState {
    write_idx: AtomicU64,
    local_dropped_full: AtomicU64,
    local_invalid: AtomicU64,
    retired: AtomicBool,
}

#[repr(align(256))]
struct ConsumerState {
    read_idx: AtomicU64,
}

pub(crate) struct SpscRing {
    prod: ProducerState,
    cons: ConsumerState,
    capacity: u64,
    mask: usize,
    slots: Box<[SampleSlot]>,
    closed: Arc<AtomicBool>,
}

impl SpscRing {
    fn new(capacity: usize, closed: Arc<AtomicBool>) -> Self {
        debug_assert!(capacity >= 2 && capacity.is_power_of_two());
        // Allocate and eagerly touch every slot on the producer thread to pre-fault pages.
        let mut vec = Vec::with_capacity(capacity);
        for _ in 0..capacity {
            vec.push(SampleSlot {
                meta: AtomicU64::new(0),
                value: AtomicI64::new(0),
            });
        }
        Self {
            prod: ProducerState {
                write_idx: AtomicU64::new(0),
                local_dropped_full: AtomicU64::new(0),
                local_invalid: AtomicU64::new(0),
                retired: AtomicBool::new(false),
            },
            cons: ConsumerState {
                read_idx: AtomicU64::new(0),
            },
            capacity: capacity as u64,
            mask: capacity - 1,
            slots: vec.into_boxed_slice(),
            closed,
        }
    }

    fn retire(&self) {
        self.prod.retired.store(true, Release);
    }

    pub(crate) fn retired(&self) -> bool {
        self.prod.retired.load(Acquire)
    }

    pub(crate) fn empty(&self) -> bool {
        self.cons.read_idx.load(Relaxed) == self.prod.write_idx.load(Acquire)
    }

    fn dropped_full(&self) -> u64 {
        self.prod.local_dropped_full.load(Relaxed)
    }

    fn invalid(&self) -> u64 {
        self.prod.local_invalid.load(Relaxed)
    }

    pub(crate) fn drain(&self, mut f: impl FnMut(u32, u32, i64)) -> usize {
        let r = self.cons.read_idx.load(Relaxed);
        let w = self.prod.write_idx.load(Acquire);
        let avail = w.wrapping_sub(r) as usize;
        if avail == 0 {
            return 0;
        }
        let slots = &self.slots;
        let mask = self.mask;
        for i in 0..avail {
            let idx = (r.wrapping_add(i as u64) as usize) & mask;
            if let Some(slot) = slots.get(idx) {
                let meta = slot.meta.load(Relaxed);
                let value = slot.value.load(Relaxed);
                f(meta as u32, (meta >> 32) as u32, value);
            }
        }
        self.cons
            .read_idx
            .store(r.wrapping_add(avail as u64), Release);
        avail
    }
}

/// Single-thread-owned, lock-free recorder backed by a dedicated per-thread SPSC ring buffer.
///
/// `ThreadRecorder` is `Send` but `!Sync` via `Cell<u64>`, so Rust enforces single-thread
/// hot-path ownership at compile time without `unsafe`. Dropping a `ThreadRecorder` retires its
/// ring safely while the collector drains remaining samples and folds counters.
pub struct ThreadRecorder {
    ring: Arc<SpscRing>,
    cached_write_idx: Cell<u64>,
    cached_read_idx: Cell<u64>,
}

impl ThreadRecorder {
    fn new(ring: Arc<SpscRing>) -> Self {
        Self {
            ring,
            cached_write_idx: Cell::new(0),
            cached_read_idx: Cell::new(0),
        }
    }

    fn is_closed(&self) -> bool {
        self.ring.closed.load(Acquire)
    }

    /// Wait-free hot path: zero locks, zero heap allocations, zero syscalls, zero atomic RMWs.
    /// Accepts any nonnegative integer observation value (unit-agnostic).
    #[inline]
    pub fn record(&self, handle: SeriesHandle, value: i64) -> bool {
        self.try_push(handle.id, PINNED_GENERATION, value)
    }

    #[inline(always)]
    pub(crate) fn try_push(&self, series_id: u32, generation: u32, value: i64) -> bool {
        if self.ring.closed.load(Relaxed) {
            return false;
        }
        if series_id == SeriesHandle::INVALID.id {
            return false;
        }
        if value < 0 {
            let prev = self.ring.prod.local_invalid.load(Relaxed);
            self.ring.prod.local_invalid.store(prev + 1, Relaxed);
            return false;
        }
        let w = self.cached_write_idx.get();
        let mut r = self.cached_read_idx.get();
        let capacity = self.ring.capacity;
        if w.wrapping_sub(r) == capacity {
            r = self.ring.cons.read_idx.load(Acquire);
            self.cached_read_idx.set(r);
            if w.wrapping_sub(r) == capacity {
                let prev = self.ring.prod.local_dropped_full.load(Relaxed);
                self.ring.prod.local_dropped_full.store(prev + 1, Relaxed);
                return false;
            }
        }
        let meta = ((generation as u64) << 32) | (series_id as u64);
        if let Some(slot) = self.ring.slots.get((w as usize) & self.ring.mask) {
            slot.meta.store(meta, Relaxed);
            slot.value.store(value, Relaxed);
            let next_w = w.wrapping_add(1);
            self.cached_write_idx.set(next_w);
            self.ring.prod.write_idx.store(next_w, Release);
            return true;
        }
        false
    }
}

impl Drop for ThreadRecorder {
    fn drop(&mut self) {
        self.ring.retire();
    }
}

#[inline]
fn hash_series_parts(metric_name: &str, tags: Tags<'_>) -> u64 {
    const OFFSET: u64 = 14695981039346656037;
    const PRIME: u64 = 1099511628211;
    let mut h = OFFSET;
    for &b in metric_name.as_bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(PRIME);
    }
    h ^= 0xff;
    h = h.wrapping_mul(PRIME);
    for tag in tags.0 {
        for &b in tag.as_bytes() {
            h ^= u64::from(b);
            h = h.wrapping_mul(PRIME);
        }
        h ^= 0xff;
        h = h.wrapping_mul(PRIME);
    }
    h
}

#[derive(Default)]
struct CacheEntry {
    occupied: bool,
    hash: u64,
    id: u32,
    generation: u32,
    key: SeriesKey,
}

// Monomorphized zero-allocation-on-hit open-addressing cache for legacy report() calls.
// Avoids trait-object indirect dispatch overhead measured on HashMap + Borrow<dyn KeyRef>.
#[derive(Default)]
struct LocalKeyCache {
    entries: Vec<CacheEntry>,
    count: usize,
}

impl LocalKeyCache {
    #[inline]
    fn find(&self, metric_name: &str, tags: Tags<'_>, hash: u64) -> Option<(u32, u32)> {
        if self.entries.is_empty() {
            return None;
        }
        let mask = self.entries.len() - 1;
        let mut i = (hash as usize) & mask;
        loop {
            let e = &self.entries[i];
            if !e.occupied {
                return None;
            }
            if e.hash == hash && e.key.matches(metric_name, tags) {
                return Some((e.id, e.generation));
            }
            i = (i + 1) & mask;
        }
    }

    fn place(table: &mut [CacheEntry], entry: CacheEntry) {
        let mask = table.len() - 1;
        let mut i = (entry.hash as usize) & mask;
        while table[i].occupied {
            i = (i + 1) & mask;
        }
        table[i] = entry;
    }

    // Caller guarantees key is absent (invoked only after find() returned None).
    fn insert_absent(
        &mut self,
        metric_name: &str,
        tags: Tags<'_>,
        hash: u64,
        id: u32,
        generation: u32,
        max_entries: usize,
    ) {
        if self.count >= max_entries {
            return;
        }
        if self.entries.is_empty() {
            self.entries.resize_with(32, CacheEntry::default);
        } else if (self.count + 1) * 10 >= self.entries.len() * 7 {
            let mut next = Vec::with_capacity(self.entries.len() * 2);
            next.resize_with(self.entries.len() * 2, CacheEntry::default);
            for e in std::mem::take(&mut self.entries) {
                if e.occupied {
                    Self::place(&mut next, e);
                }
            }
            self.entries = next;
        }
        Self::place(
            &mut self.entries,
            CacheEntry {
                occupied: true,
                hash,
                id,
                generation,
                key: SeriesKey::new(metric_name, tags),
            },
        );
        self.count += 1;
    }

    fn clear(&mut self) {
        for e in &mut self.entries {
            if e.occupied {
                e.occupied = false;
                e.key = SeriesKey::default();
            }
        }
        self.count = 0;
    }
}

struct LegacyThreadBinding {
    ingress_id: u64,
    recorder: ThreadRecorder,
    cache_epoch: u64,
    cache: LocalKeyCache,
}

thread_local! {
    static LEGACY_TABLE: RefCell<Vec<LegacyThreadBinding>> = const { RefCell::new(Vec::new()) };
}

pub(crate) struct SlotMeta {
    pub key: SeriesKey,
    pub generation: u32,
    pub pinned: bool,
    pub allocated: bool,
}

struct RegistryState {
    slots: Vec<SlotMeta>,
    free_ids: Vec<u32>,
    pinned_count: usize,
    key_to_id: HashMap<SeriesKey, u32>,
}

struct RingsState {
    all_rings: Vec<Arc<SpscRing>>,
    pending_rings: Vec<Arc<SpscRing>>,
    retired_dropped_full: u64,
    retired_invalid: u64,
}

pub(crate) struct ObservationIngress {
    instance_id: u64,
    max_active_series: usize,
    registry_capacity: usize,
    ring_capacity: usize,
    closed: Arc<AtomicBool>,
    stats: Arc<StatsCounters>,
    registry: Mutex<RegistryState>,
    registry_version: AtomicU64,
    reclaim_epoch: AtomicU64,
    rings: Mutex<RingsState>,
    has_pending_rings: AtomicBool,
    stop_mu: Mutex<()>,
    stop_cv: Condvar,
}

impl ObservationIngress {
    pub fn new(max_active_series: usize, ring_capacity: usize, stats: Arc<StatsCounters>) -> Self {
        let initial = max_active_series.min(2048);
        let registry_capacity = max_active_series.saturating_mul(4).max(1024);
        Self {
            instance_id: NEXT_INGRESS_ID.fetch_add(1, Relaxed),
            max_active_series,
            registry_capacity,
            ring_capacity,
            closed: Arc::new(AtomicBool::new(false)),
            stats,
            registry: Mutex::new(RegistryState {
                slots: Vec::with_capacity(initial),
                free_ids: Vec::new(),
                pinned_count: 0,
                key_to_id: HashMap::with_capacity(initial),
            }),
            registry_version: AtomicU64::new(0),
            reclaim_epoch: AtomicU64::new(1),
            rings: Mutex::new(RingsState {
                all_rings: Vec::new(),
                pending_rings: Vec::new(),
                retired_dropped_full: 0,
                retired_invalid: 0,
            }),
            has_pending_rings: AtomicBool::new(false),
            stop_mu: Mutex::new(()),
            stop_cv: Condvar::new(),
        }
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Acquire)
    }

    pub fn max_active_series(&self) -> usize {
        self.max_active_series
    }

    pub fn stats(&self) -> &Arc<StatsCounters> {
        &self.stats
    }

    pub fn take_pending_rings(&self, out: &mut Vec<Arc<SpscRing>>) {
        if !self.has_pending_rings.load(Acquire) {
            return;
        }
        let mut rings = self.rings.lock().unwrap();
        out.append(&mut rings.pending_rings);
        self.has_pending_rings.store(false, Relaxed);
    }

    pub fn retire_drained_ring(&self, ring: &Arc<SpscRing>) {
        let dropped = ring.dropped_full();
        let invalid = ring.invalid();
        let mut rings = self.rings.lock().unwrap();
        rings.retired_dropped_full += dropped;
        rings.retired_invalid += invalid;
        rings.all_rings.retain(|r| !Arc::ptr_eq(r, ring));
    }

    pub fn sync_registry_if_changed(
        &self,
        collector_version: &mut u64,
        mut f: impl FnMut(&[SlotMeta], usize),
    ) {
        let version = self.registry_version.load(Acquire);
        if version == *collector_version {
            return;
        }
        let reg = self.registry.lock().unwrap();
        f(&reg.slots, reg.pinned_count);
        *collector_version = self.registry_version.load(Relaxed);
    }

    pub fn reclaim_dynamic_ids(&self, ids: &[usize]) -> bool {
        let mut reclaimed = false;
        let mut reg = self.registry.lock().unwrap();
        let RegistryState {
            slots,
            free_ids,
            key_to_id,
            ..
        } = &mut *reg;
        for &i in ids {
            if let Some(slot) = slots.get_mut(i) {
                if slot.allocated && !slot.pinned {
                    let old_key = std::mem::take(&mut slot.key);
                    key_to_id.remove(&old_key);
                    slot.allocated = false;
                    free_ids.push(i as u32);
                    reclaimed = true;
                }
            }
        }
        if reclaimed {
            self.registry_version.fetch_add(1, Release);
            self.reclaim_epoch.fetch_add(1, Release);
        }
        reclaimed
    }

    fn allocate_slot_locked(
        &self,
        reg: &mut RegistryState,
        key: SeriesKey,
        pin: bool,
    ) -> (u32, u32) {
        let (id, generation) = if let Some(id) = reg.free_ids.pop() {
            let slot = &mut reg.slots[id as usize];
            slot.key = key.clone();
            slot.generation = slot.generation.wrapping_add(1).max(1);
            slot.pinned = pin;
            slot.allocated = true;
            (id, slot.generation)
        } else {
            let id = reg.slots.len() as u32;
            reg.slots.push(SlotMeta {
                key: key.clone(),
                generation: 1,
                pinned: pin,
                allocated: true,
            });
            (id, 1)
        };
        reg.key_to_id.insert(key, id);
        if pin {
            reg.pinned_count += 1;
        }
        self.registry_version.fetch_add(1, Release);
        (id, generation)
    }

    pub fn register_series(
        &self,
        metric_name: &str,
        tags: Tags<'_>,
    ) -> Result<SeriesHandle, Error> {
        if metric_name.is_empty() {
            return Err(Error("metric_name must be nonempty".into()));
        }
        if self.is_closed() {
            return Err(Error("reporter is closed".into()));
        }
        let key = SeriesKey::new(metric_name, tags);
        let mut reg = self.registry.lock().unwrap();
        if self.is_closed() {
            return Err(Error("reporter is closed".into()));
        }
        if let Some(&id) = reg.key_to_id.get(&key) {
            if !reg.slots[id as usize].pinned {
                if reg.pinned_count >= self.max_active_series {
                    return Err(Error("max_active_series limit reached".into()));
                }
                reg.slots[id as usize].pinned = true;
                reg.pinned_count += 1;
                self.registry_version.fetch_add(1, Release);
            }
            return Ok(SeriesHandle { id });
        }
        if reg.pinned_count >= self.max_active_series {
            return Err(Error("max_active_series limit reached".into()));
        }
        let (id, _) = self.allocate_slot_locked(&mut reg, key, true);
        Ok(SeriesHandle { id })
    }

    pub fn attach_ring(&self) -> Result<ThreadRecorder, Error> {
        if self.is_closed() {
            return Err(Error("reporter is closed".into()));
        }
        // Allocate and pre-fault ring storage on the producer thread before locking.
        let ring = Arc::new(SpscRing::new(self.ring_capacity, self.closed.clone()));
        {
            let mut rings = self.rings.lock().unwrap();
            if self.is_closed() {
                return Err(Error("reporter is closed".into()));
            }
            rings.all_rings.push(ring.clone());
            rings.pending_rings.push(ring.clone());
            self.has_pending_rings.store(true, Release);
        }
        Ok(ThreadRecorder::new(ring))
    }

    fn resolve_or_register_dynamic(&self, metric_name: &str, tags: Tags<'_>) -> Option<(u32, u32)> {
        let key = SeriesKey::new(metric_name, tags);
        let mut reg = self.registry.lock().unwrap();
        if self.is_closed() {
            return None;
        }
        if let Some(&id) = reg.key_to_id.get(&key) {
            return Some((id, reg.slots[id as usize].generation));
        }
        if reg.free_ids.is_empty() && reg.slots.len() >= self.registry_capacity {
            return None;
        }
        Some(self.allocate_slot_locked(&mut reg, key, false))
    }

    pub fn report(&self, value: i64, metric_name: &str, tags: Tags<'_>) {
        if self.closed.load(Relaxed) {
            return;
        }
        if value < 0 {
            self.stats.invalid_intervals.fetch_add(1, Relaxed);
            return;
        }
        let _ = LEGACY_TABLE.try_with(|cell| {
            let mut table = cell.borrow_mut();
            let pos = match table.iter().position(|b| b.ingress_id == self.instance_id) {
                Some(idx) => idx,
                None => {
                    table.retain(|b| !b.recorder.is_closed());
                    let Ok(recorder) = self.attach_ring() else {
                        return;
                    };
                    table.push(LegacyThreadBinding {
                        ingress_id: self.instance_id,
                        recorder,
                        cache_epoch: 0,
                        cache: LocalKeyCache::default(),
                    });
                    table.len() - 1
                }
            };
            let binding = &mut table[pos];
            let epoch = self.reclaim_epoch.load(Relaxed);
            if binding.cache_epoch != epoch {
                binding.cache.clear();
                binding.cache_epoch = epoch;
            }
            let hash = hash_series_parts(metric_name, tags);
            let (id, generation) = match binding.cache.find(metric_name, tags, hash) {
                Some(hit) => hit,
                None => {
                    let Some((id, generation)) =
                        self.resolve_or_register_dynamic(metric_name, tags)
                    else {
                        if !self.is_closed() {
                            self.stats.dropped_new_series.fetch_add(1, Relaxed);
                        }
                        return;
                    };
                    binding.cache.insert_absent(
                        metric_name,
                        tags,
                        hash,
                        id,
                        generation,
                        self.registry_capacity,
                    );
                    (id, generation)
                }
            };
            binding.recorder.try_push(id, generation, value);
        });
    }

    pub fn stop(&self) {
        let _guard = self.stop_mu.lock().unwrap();
        self.closed.store(true, Release);
        self.stop_cv.notify_all();
    }

    pub fn wait_step(&self, deadline: Instant, poll_interval: Duration) -> Wake {
        if self.closed.load(Acquire) {
            return Wake::Stop;
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Wake::Deadline;
        }
        let step = remaining.min(poll_interval);
        let guard = self.stop_mu.lock().unwrap();
        if self.closed.load(Acquire) {
            return Wake::Stop;
        }
        let _ = self.stop_cv.wait_timeout(guard, step).unwrap();
        if self.closed.load(Acquire) {
            Wake::Stop
        } else if Instant::now() >= deadline {
            Wake::Deadline
        } else {
            Wake::Poll
        }
    }

    pub fn snapshot_stats(&self) -> ReporterStats {
        let mut out = self.stats.snapshot_shared();
        let rings = self.rings.lock().unwrap();
        let mut dropped_full = rings.retired_dropped_full;
        let mut invalid = rings.retired_invalid;
        for ring in &rings.all_rings {
            dropped_full += ring.dropped_full();
            invalid += ring.invalid();
        }
        out.dropped_queue_full_observations += dropped_full;
        out.invalid_intervals += invalid;
        out
    }
}

impl Drop for ObservationIngress {
    fn drop(&mut self) {
        self.closed.store(true, Release);
    }
}
