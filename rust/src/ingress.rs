use crate::accumulator::SeriesKey;
use crate::types::Tags;
use crate::window::{StatsCounters, WindowManager};
use std::cell::Cell;
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Condvar, Mutex,
};
use std::time::Instant;

const SHARDS: usize = 32;
const CAPACITY: usize = 1024;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Phase {
    Warming,
    Recording,
    Recovering,
    Stopped,
}

// Separate independently locked shards on CPUs with 128-byte cache lines.
#[repr(align(128))]
struct Shard {
    phase: Phase,
    pending: ObservationBuffer,
}

#[derive(Default)]
struct ObservationBuffer {
    values: Vec<i64>,
    // Each run owns its key and ends at an exclusive offset into values.
    runs: Vec<(usize, SeriesKey)>,
}

impl ObservationBuffer {
    fn new() -> Self {
        Self {
            values: Vec::with_capacity(CAPACITY),
            runs: Vec::with_capacity(CAPACITY),
        }
    }

    fn push(&mut self, value: i64, name: &str, tags: Tags<'_>) {
        self.values.push(value);
        let end = self.values.len();
        match self.runs.last_mut() {
            Some((prev_end, key)) if key.metric_name == name && key.tags == tags.0 => {
                *prev_end = end;
            }
            _ => self.runs.push((end, SeriesKey::new(name, tags))),
        }
    }

    fn consume(&mut self, windows: &mut WindowManager) {
        let mut start = 0;
        for (end, key) in self.runs.drain(..) {
            windows.record_series(key, &self.values[start..end]);
            start = end;
        }
        self.values.clear();
    }
}

// The collector alone owns the detached buffers, including while producers refill each shard.
pub(crate) struct Buffers([ObservationBuffer; SHARDS]);

impl Buffers {
    pub fn new() -> Self {
        Self(std::array::from_fn(|_| ObservationBuffer::new()))
    }

    pub fn drain(&mut self, ingress: &ObservationIngress, windows: &mut WindowManager) {
        for (shard, batch) in ingress.shards.iter().zip(&mut self.0) {
            std::mem::swap(&mut shard.lock().unwrap().pending, batch);
            batch.consume(windows);
        }
    }

    pub fn cut(&mut self, ingress: &ObservationIngress, phase: Phase, windows: &mut WindowManager) {
        let mut locks = ingress.shards.each_ref().map(|s| s.lock().unwrap());
        for (shard, batch) in locks.iter_mut().zip(&mut self.0) {
            if !(shard.phase == Phase::Warming && phase == Phase::Recovering) {
                shard.phase = phase;
            }
            std::mem::swap(&mut shard.pending, batch);
            if phase == Phase::Stopped {
                shard.pending = ObservationBuffer::default();
            }
        }
        drop(locks);
        for batch in &mut self.0 {
            batch.consume(windows);
        }
    }
}

pub(crate) enum Wake {
    Input,
    Deadline,
    Stop,
}

pub(crate) struct ObservationIngress {
    shards: [Mutex<Shard>; SHARDS],
    closed: AtomicBool,
    has_input: Mutex<bool>,
    changed: Condvar,
    pub stats: Arc<StatsCounters>,
}

impl ObservationIngress {
    pub fn new(stats: Arc<StatsCounters>) -> Self {
        Self {
            shards: std::array::from_fn(|_| {
                Mutex::new(Shard {
                    phase: Phase::Warming,
                    pending: ObservationBuffer::new(),
                })
            }),
            closed: AtomicBool::new(false),
            has_input: Mutex::new(false),
            changed: Condvar::new(),
            stats,
        }
    }

    pub fn report(&self, value: i64, name: &str, tags: Tags<'_>) {
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        if value < 0 {
            self.stats.invalid_intervals.fetch_add(1, Ordering::Relaxed);
            return;
        }
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        thread_local! { static CURSOR: Cell<(usize, u8)> = const { Cell::new((0, 0)) }; }
        let index = CURSOR.with(|cursor| {
            let (mut index, mut left) = cursor.get();
            if left == 0 {
                index = NEXT.fetch_add(1, Ordering::Relaxed) % SHARDS;
                left = 64;
            }
            cursor.set((index, left - 1));
            index
        });
        let mut shard = self.shards[index].lock().unwrap();
        match shard.phase {
            Phase::Warming | Phase::Stopped => return,
            Phase::Recovering => {
                self.stats
                    .dropped_partial_window_observations
                    .fetch_add(1, Ordering::Relaxed);
                return;
            }
            Phase::Recording if shard.pending.values.len() == CAPACITY => {
                self.stats.drop_queue_full();
                return;
            }
            Phase::Recording => {}
        }
        let wake = shard.pending.values.is_empty();
        shard.pending.push(value, name, tags);
        drop(shard);
        if wake {
            *self.has_input.lock().unwrap() = true;
            self.changed.notify_one();
        }
    }

    pub fn stop(&self) {
        let _guard = self.has_input.lock().unwrap();
        self.closed.store(true, Ordering::Release);
        self.changed.notify_one();
    }

    pub fn wait(&self, deadline: Instant) -> Wake {
        let mut input = self.has_input.lock().unwrap();
        loop {
            if self.closed.load(Ordering::Acquire) {
                return Wake::Stop;
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Wake::Deadline;
            }
            if std::mem::take(&mut *input) {
                return Wake::Input;
            }
            input = self.changed.wait_timeout(input, remaining).unwrap().0;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{sync::Barrier, thread, time::Duration};

    #[test]
    fn submissions_overlapping_a_cut_belong_to_exactly_one_minute() {
        let stats = Arc::new(StatsCounters::default());
        let ingress = ObservationIngress::new(stats.clone());
        let mut windows = WindowManager::new(1, stats);
        let mut buffers = Buffers::new();
        buffers.cut(&ingress, Phase::Recording, &mut windows);
        windows.rotate(60000);
        let report = |n| ingress.report(n, "hot", Tags::default());
        report(1);
        let last = ingress.shards[SHARDS - 1].lock().unwrap();
        let ready = Barrier::new(16);
        let first = thread::scope(|scope| {
            let rotating = scope.spawn(|| {
                buffers.cut(&ingress, Phase::Recording, &mut windows);
                windows.rotate(120000)
            });
            let deadline = Instant::now() + Duration::from_secs(5);
            while ingress.shards[0].try_lock().is_ok() {
                assert!(
                    Instant::now() < deadline,
                    "cut did not acquire the first shard"
                );
                thread::yield_now();
            }
            for n in 2..=16 {
                let ready = &ready;
                scope.spawn(move || {
                    ready.wait();
                    report(n);
                });
            }
            ready.wait();
            drop(last);
            rotating.join().unwrap()
        });
        report(17);
        buffers.cut(&ingress, Phase::Recording, &mut windows);
        let second = windows.rotate(180000);
        assert_eq!((first.len(), second.len()), (1, 1));
        let (a, b) = (&first[0], &second[0]);
        assert_eq!((a.timestamp_ms_utc, b.timestamp_ms_utc), (60000, 120000));
        assert_eq!(
            (a.min, b.max, a.count + b.count, a.sum + b.sum),
            (1, 17, 17, 153)
        );
    }
}
