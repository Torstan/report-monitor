use crate::accumulator::{MetricRow, SeriesKey};
use crate::types::{Error, ReporterStats, SeriesHandle, Tags};
use crate::window::{StatsCounters, WindowManager};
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

const FLAG_ALLOCATED: u8 = 1;
const FLAG_PINNED: u8 = 2;
const FLAG_INACTIVE_ONCE: u8 = 4;
const FLAG_ACTIVE: u8 = 8;
const FLAG_STATE_MASK: u8 = FLAG_ALLOCATED | FLAG_PINNED;

static NEXT_INGRESS_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Phase {
    Warming,
    Recording,
    Recovering,
    Stopped,
}

pub(crate) enum Wake {
    Poll,
    Deadline,
    Stop,
}

#[repr(C, align(16))]
struct SampleSlot {
    // High 32 bits: generation (0 = pinned SeriesHandle; >0 = dynamic Report() generation).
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

    fn retired(&self) -> bool {
        self.prod.retired.load(Acquire)
    }

    fn empty(&self) -> bool {
        self.cons.read_idx.load(Relaxed) == self.prod.write_idx.load(Acquire)
    }

    fn dropped_full(&self) -> u64 {
        self.prod.local_dropped_full.load(Relaxed)
    }

    fn invalid(&self) -> u64 {
        self.prod.local_invalid.load(Relaxed)
    }

    fn drain(&self, mut f: impl FnMut(u32, u32, i64)) -> usize {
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

/// Producer-owned handle to one SPSC ring. Automatically `Send + !Sync` via `Cell<u64>`,
/// enforcing single-thread hot-path ownership at compile time without `unsafe`.
pub(crate) struct RingProducer {
    ring: Arc<SpscRing>,
    cached_write_idx: Cell<u64>,
    cached_read_idx: Cell<u64>,
}

impl RingProducer {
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

    #[inline(always)]
    pub(crate) fn try_push(&self, series_id: u32, value: i64, generation: u32) -> bool {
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

impl Drop for RingProducer {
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
    producer: RingProducer,
    cache_epoch: u64,
    cache: LocalKeyCache,
}

thread_local! {
    static LEGACY_TABLE: RefCell<Vec<LegacyThreadBinding>> = const { RefCell::new(Vec::new()) };
}

struct SlotMeta {
    key: SeriesKey,
    generation: u32,
    pinned: bool,
    allocated: bool,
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
    pub stats: Arc<StatsCounters>,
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

    pub fn is_closed(&self) -> bool {
        self.closed.load(Acquire)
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

    pub fn attach_ring(&self) -> Result<RingProducer, Error> {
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
        Ok(RingProducer::new(ring))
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
                    table.retain(|b| !b.producer.is_closed());
                    let Ok(producer) = self.attach_ring() else {
                        return;
                    };
                    table.push(LegacyThreadBinding {
                        ingress_id: self.instance_id,
                        producer,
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
            binding.producer.try_push(id, value, generation);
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
        let mut out = self.stats.snapshot();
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

/// Collector-exclusive metadata mirror (separated from `rings` so `drain` borrows both
/// disjointly without cloning/dropping `Arc<SpscRing>` on every poll cycle).
struct CollectorMeta {
    version: u64,
    pinned_count: usize,
    keys: Vec<SeriesKey>,
    generations: Vec<u32>,
    flags: Vec<u8>,
    active_ids_scratch: Vec<u32>,
}

impl CollectorMeta {
    fn new() -> Self {
        Self {
            version: 0,
            pinned_count: 0,
            keys: Vec::new(),
            generations: Vec::new(),
            flags: Vec::new(),
            active_ids_scratch: Vec::new(),
        }
    }

    fn sync(&mut self, ingress: &ObservationIngress, windows: &mut WindowManager) {
        let version = ingress.registry_version.load(Acquire);
        if version == self.version {
            return;
        }
        let reg = ingress.registry.lock().unwrap();
        let n = reg.slots.len();
        if self.keys.len() < n {
            self.keys.resize_with(n, SeriesKey::default);
            self.generations.resize(n, 0);
            self.flags.resize(n, 0);
        }
        for (i, slot) in reg.slots.iter().enumerate() {
            let state_flags =
                (u8::from(slot.allocated) * FLAG_ALLOCATED) | (u8::from(slot.pinned) * FLAG_PINNED);
            let old_state = self.flags[i] & FLAG_STATE_MASK;
            if self.generations[i] != slot.generation || old_state != state_flags {
                if slot.allocated {
                    self.keys[i] = slot.key.clone();
                } else {
                    self.keys[i] = SeriesKey::default();
                }
                if slot.pinned && (old_state & FLAG_PINNED) == 0 {
                    windows.mark_pinned(i as u32);
                }
                self.generations[i] = slot.generation;
                self.flags[i] = state_flags;
            }
        }
        self.pinned_count = reg.pinned_count;
        self.version = ingress.registry_version.load(Relaxed);
    }

    #[inline]
    fn matches_sample(&self, series_id: u32, generation: u32) -> bool {
        let idx = series_id as usize;
        if idx >= self.flags.len() {
            return false;
        }
        let f = self.flags[idx];
        if generation == 0 {
            (f & FLAG_PINNED) != 0
        } else {
            (f & FLAG_ALLOCATED) != 0 && self.generations[idx] == generation
        }
    }

    fn reclaim_inactive_dynamic(
        &mut self,
        ingress: &ObservationIngress,
        windows: &mut WindowManager,
    ) {
        let has_dynamic = self
            .flags
            .iter()
            .any(|&f| (f & FLAG_ALLOCATED) != 0 && (f & FLAG_PINNED) == 0);
        if !has_dynamic {
            return;
        }
        for &id in &self.active_ids_scratch {
            if let Some(flag) = self.flags.get_mut(id as usize) {
                *flag = (*flag & !FLAG_INACTIVE_ONCE) | FLAG_ACTIVE;
            }
        }
        // Two-rotation grace period: mark inactive dynamic slots once on their first
        // inactive recording rotation, and reclaim only after a second consecutive
        // inactive recording rotation. This prevents reclaiming warm-up keys or keys
        // registered concurrently between drain() and rotate().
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
        let mut reclaimed = false;
        {
            let mut reg = ingress.registry.lock().unwrap();
            let RegistryState {
                slots,
                free_ids,
                key_to_id,
                ..
            } = &mut *reg;
            for i in to_reclaim {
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
                ingress.registry_version.fetch_add(1, Release);
                ingress.reclaim_epoch.fetch_add(1, Release);
            }
        }
        if reclaimed {
            self.sync(ingress, windows);
        }
    }
}

/// Collector-exclusive mirror state (single-consumer ownership enforced by Rust without locks).
pub(crate) struct CollectorState {
    meta: CollectorMeta,
    rings: Vec<Arc<SpscRing>>,
}

impl CollectorState {
    pub fn new() -> Self {
        Self {
            meta: CollectorMeta::new(),
            rings: Vec::new(),
        }
    }

    fn sync_pending_rings(&mut self, ingress: &ObservationIngress) {
        if !ingress.has_pending_rings.load(Acquire) {
            return;
        }
        let mut rings = ingress.rings.lock().unwrap();
        self.rings.append(&mut rings.pending_rings);
        ingress.has_pending_rings.store(false, Relaxed);
    }

    pub fn drain(
        &mut self,
        ingress: &ObservationIngress,
        phase: Phase,
        windows: &mut WindowManager,
    ) {
        self.sync_pending_rings(ingress);
        self.meta.sync(ingress, windows);

        let mut recovering_dropped = 0u64;
        let mut i = 0;
        while i < self.rings.len() {
            let retired_and_empty = {
                let ring = &self.rings[i];
                let meta = &mut self.meta;
                match phase {
                    Phase::Recording => {
                        ring.drain(|series_id, generation, value| {
                            if !meta.matches_sample(series_id, generation) {
                                meta.sync(ingress, windows);
                            }
                            if meta.matches_sample(series_id, generation) {
                                let is_pinned = (meta.flags[series_id as usize] & FLAG_PINNED) != 0;
                                windows.record(series_id, value, is_pinned, meta.pinned_count);
                            } else if generation != 0 {
                                ingress.stats.dropped_observations.fetch_add(1, Relaxed);
                            }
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
                let dropped = ring.dropped_full();
                let invalid = ring.invalid();
                let mut rings = ingress.rings.lock().unwrap();
                rings.retired_dropped_full += dropped;
                rings.retired_invalid += invalid;
                rings.all_rings.retain(|r| !Arc::ptr_eq(r, &ring));
            } else {
                i += 1;
            }
        }

        if recovering_dropped > 0 {
            ingress
                .stats
                .dropped_partial_window_observations
                .fetch_add(recovering_dropped, Relaxed);
        }
    }

    pub fn rotate(
        &mut self,
        ingress: &ObservationIngress,
        boundary_ms: i64,
        windows: &mut WindowManager,
        reclaim_dynamic: bool,
    ) -> Vec<MetricRow> {
        self.meta.sync(ingress, windows);
        let rows = windows.rotate(
            boundary_ms,
            &self.meta.keys,
            Some(&mut self.meta.active_ids_scratch),
        );
        if reclaim_dynamic {
            self.meta.reclaim_inactive_dynamic(ingress, windows);
        }
        rows
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::DEFAULT_SPSC_RING_CAPACITY;
    use std::{sync::Barrier, thread};

    #[test]
    fn concurrent_thread_recorder_submissions_across_rotation_belong_to_exactly_one_minute() {
        let stats = Arc::new(StatsCounters::default());
        let ingress = Arc::new(ObservationIngress::new(
            16,
            DEFAULT_SPSC_RING_CAPACITY,
            stats.clone(),
        ));
        let mut windows = WindowManager::new(16, stats);
        let mut collector = CollectorState::new();
        let handle = ingress.register_series("hot", Tags::default()).unwrap();

        collector.drain(&ingress, Phase::Warming, &mut windows);
        let _ = collector.rotate(&ingress, 60_000, &mut windows, false);

        let ready = Barrier::new(9);
        let (first, second) = thread::scope(|scope| {
            let mut workers = Vec::new();
            for t in 0..8u64 {
                let ingress = ingress.clone();
                let ready = &ready;
                workers.push(scope.spawn(move || {
                    let producer = ingress.attach_ring().unwrap();
                    ready.wait();
                    for i in 1..=200i64 {
                        assert!(producer.try_push(handle.id, i + (t as i64) * 1000, 0));
                    }
                }));
            }
            ready.wait();
            collector.drain(&ingress, Phase::Recording, &mut windows);
            let first = collector.rotate(&ingress, 120_000, &mut windows, true);
            for w in workers {
                w.join().unwrap();
            }
            collector.drain(&ingress, Phase::Recording, &mut windows);
            let second = collector.rotate(&ingress, 180_000, &mut windows, true);
            (first, second)
        });

        let expected_count: i64 = 8 * 200;
        let expected_sum: i64 = (0..8i64)
            .flat_map(|t| (1..=200i64).map(move |i| i + t * 1000))
            .sum();
        let total_count: i64 = first.iter().chain(&second).map(|r| r.count).sum();
        let total_sum: i64 = first.iter().chain(&second).map(|r| r.sum).sum();
        assert_eq!(total_count, expected_count);
        assert_eq!(total_sum, expected_sum);
    }

    #[test]
    fn reclaims_inactive_dynamic_ids_and_protects_pinned_quota() {
        let stats = Arc::new(StatsCounters::default());
        let ingress = ObservationIngress::new(3, 128, stats.clone());
        let mut windows = WindowManager::new(3, stats);
        let mut collector = CollectorState::new();

        let pinned = ingress
            .register_series("pinned_metric", ["p"].into())
            .unwrap();
        let _ = collector.rotate(&ingress, 60_000, &mut windows, false);

        // Fill dynamic slots beyond max_active_series (limit=3, 1 pinned => 2 dynamic allowed).
        for i in 0..5 {
            ingress.report(10 + i, &format!("dyn_a_{i}"), Tags::default());
        }
        collector.drain(&ingress, Phase::Recording, &mut windows);
        let snap = ingress.snapshot_stats();
        assert_eq!(snap.active_series, 2);
        assert_eq!(snap.dropped_new_series, 3);

        // Pinned handle still gets its reserved 3rd slot!
        let prod = ingress.attach_ring().unwrap();
        assert!(prod.try_push(pinned.id, 99, 0));
        collector.drain(&ingress, Phase::Recording, &mut windows);
        assert_eq!(ingress.snapshot_stats().active_series, 3);

        // Rotate: inactive dynamic IDs enter 1-window grace period, then reclaim on next rotation.
        let rows = collector.rotate(&ingress, 120_000, &mut windows, true);
        assert_eq!(rows.len(), 3);

        // Next windows with completely fresh dynamic keys must not exhaust the registry.
        for round in 0..40 {
            for k in 0..30 {
                ingress.report(1, &format!("rot_{round}_{k}"), Tags::default());
            }
            collector.drain(&ingress, Phase::Recording, &mut windows);
            let _ = collector.rotate(&ingress, 180_000 + round * 60_000, &mut windows, true);
        }
        // Pinned handle remains valid and recordable throughout all rotations.
        assert!(prod.try_push(pinned.id, 77, 0));
        collector.drain(&ingress, Phase::Recording, &mut windows);
        let final_rows = collector.rotate(&ingress, 3_000_000, &mut windows, true);
        assert_eq!(final_rows.len(), 1);
        assert_eq!(final_rows[0].key.metric_name, "pinned_metric");
        assert_eq!(final_rows[0].sum, 77);
    }

    #[test]
    fn warm_up_and_newly_registered_dynamic_keys_survive_rotation_grace_period() {
        let stats = Arc::new(StatsCounters::default());
        let ingress = ObservationIngress::new(16, 128, stats.clone());
        let mut windows = WindowManager::new(16, stats);
        let mut collector = CollectorState::new();

        // 1. Report during warm-up so the producer caches dynamic ID (gen=1).
        ingress.report(10, "warm_key", ["succ"].into());
        collector.drain(&ingress, Phase::Warming, &mut windows);
        // Transition Warming -> Recording (reclaim_dynamic = false) with an in-flight warm_key sample.
        ingress.report(42, "warm_key", ["succ"].into());
        assert!(collector
            .rotate(&ingress, 60_000, &mut windows, false)
            .is_empty());

        // 2. Register a brand-new dynamic key right between drain() and a Recording rotate().
        collector.drain(&ingress, Phase::Recording, &mut windows);
        ingress.report(99, "late_key", ["succ"].into());
        let first = collector.rotate(&ingress, 120_000, &mut windows, true);
        assert_eq!(first.len(), 1);
        assert_eq!(
            (first[0].key.metric_name.as_str(), first[0].sum),
            ("warm_key", 42)
        );

        // late_key must survive the 1-window grace period and record in the next window with zero loss.
        collector.drain(&ingress, Phase::Recording, &mut windows);
        let second = collector.rotate(&ingress, 180_000, &mut windows, true);
        assert_eq!(second.len(), 1);
        assert_eq!(
            (second[0].key.metric_name.as_str(), second[0].sum),
            ("late_key", 99)
        );
        assert_eq!(ingress.snapshot_stats().dropped_observations, 0);
    }

    #[test]
    fn mid_window_promotion_to_pinned_does_not_double_count_quota() {
        let stats = Arc::new(StatsCounters::default());
        let ingress = ObservationIngress::new(2, 128, stats.clone());
        let mut windows = WindowManager::new(2, stats);
        let mut collector = CollectorState::new();
        let _ = collector.rotate(&ingress, 60_000, &mut windows, false);

        // Admit dynamic key A first, then promote A to pinned mid-window WITHOUT sending
        // another sample for A before a new dynamic key B arrives.
        ingress.report(5, "series_a", Tags::default());
        collector.drain(&ingress, Phase::Recording, &mut windows);
        let h_a = ingress
            .register_series("series_a", Tags::default())
            .unwrap();
        assert!(h_a.is_valid());

        // Second dynamic key B must still fit in the remaining slot (limit = 2, 1 pinned A + 1 dynamic B).
        ingress.report(7, "series_b", Tags::default());
        collector.drain(&ingress, Phase::Recording, &mut windows);
        let snap = ingress.snapshot_stats();
        assert_eq!((snap.active_series, snap.dropped_new_series), (2, 0));
    }

    #[test]
    fn concurrent_dynamic_registration_while_draining_loses_zero_samples() {
        let stats = Arc::new(StatsCounters::default());
        let ingress = Arc::new(ObservationIngress::new(64, 1024, stats.clone()));
        let mut windows = WindowManager::new(64, stats);
        let mut collector = CollectorState::new();
        let _ = collector.rotate(&ingress, 60_000, &mut windows, false);

        let done = Arc::new(AtomicBool::new(false));
        let rows = thread::scope(|scope| {
            let mut producers = Vec::new();
            for t in 0..4usize {
                let ingress = ingress.clone();
                producers.push(scope.spawn(move || {
                    for k in 0..8usize {
                        let name = format!("dyn_{t}_{k}");
                        for v in 1..=50i64 {
                            ingress.report(v, &name, ["t1"].into());
                        }
                    }
                }));
            }
            let done_c = done.clone();
            let ingress_c = ingress.clone();
            let drainer = scope.spawn(move || {
                while !done_c.load(Acquire) {
                    collector.drain(&ingress_c, Phase::Recording, &mut windows);
                    thread::yield_now();
                }
                collector.drain(&ingress_c, Phase::Recording, &mut windows);
                collector.rotate(&ingress_c, 120_000, &mut windows, true)
            });
            for p in producers {
                p.join().unwrap();
            }
            done.store(true, Release);
            drainer.join().unwrap()
        });

        assert_eq!(rows.len(), 32);
        let total_count: i64 = rows.iter().map(|r| r.count).sum();
        let total_sum: i64 = rows.iter().map(|r| r.sum).sum();
        assert_eq!(total_count, 32 * 50);
        assert_eq!(total_sum, 32 * (50 * 51 / 2));
    }

    #[test]
    fn retired_ring_folds_counters_and_survives_late_drop() {
        let stats = Arc::new(StatsCounters::default());
        let ingress = ObservationIngress::new(8, 4, stats.clone());
        let mut windows = WindowManager::new(8, stats);
        let mut collector = CollectorState::new();
        let h = ingress.register_series("m", Tags::default()).unwrap();
        let _ = collector.rotate(&ingress, 60_000, &mut windows, false);

        {
            let prod = ingress.attach_ring().unwrap();
            assert!(!prod.try_push(h.id, -5, 0)); // 1 invalid
            for _ in 0..4 {
                assert!(prod.try_push(h.id, 10, 0));
            }
            assert!(!prod.try_push(h.id, 10, 0)); // 1 queue full
            assert!(!prod.try_push(h.id, 10, 0)); // 2 queue full
            let live = ingress.snapshot_stats();
            assert_eq!(
                (live.invalid_intervals, live.dropped_queue_full_observations),
                (1, 2)
            );
        } // prod drops -> retires ring

        collector.drain(&ingress, Phase::Recording, &mut windows);
        let after = ingress.snapshot_stats();
        assert_eq!(
            (
                after.accepted_observations,
                after.invalid_intervals,
                after.dropped_queue_full_observations
            ),
            (4, 1, 2)
        );

        // Late drop after ingress is dropped must remain safe.
        let late_prod = ingress.attach_ring().unwrap();
        drop(ingress);
        assert!(!late_prod.try_push(h.id, 1, 0));
        drop(late_prod);
    }
}
