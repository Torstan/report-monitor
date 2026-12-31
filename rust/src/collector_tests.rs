use super::*;
use crate::types::{ReporterStats, Tags, DEFAULT_SPSC_RING_CAPACITY};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;

fn rotate_without_drain(collector: &mut Collector) -> Vec<MetricRow> {
    let boundary = collector.core.next_boundary_ms;
    collector.core.next_boundary_ms = boundary + MINUTE_MS;
    collector.core.rotate_window(&collector.ingress, boundary)
}

#[test]
fn concurrent_thread_recorder_submissions_across_rotation_belong_to_exactly_one_minute() {
    let stats = Arc::new(StatsCounters::default());
    let ingress = Arc::new(ObservationIngress::new(
        16,
        DEFAULT_SPSC_RING_CAPACITY,
        stats,
    ));
    let (mut collector, _) = Collector::new(ingress.clone(), 0);
    let handle = ingress.register_series("hot", Tags::default()).unwrap();

    let _ = collector.on_deadline(60_000);

    let ready = Barrier::new(9);
    let (first, second) = thread::scope(|scope| {
        let mut workers = Vec::new();
        for t in 0..8u64 {
            let ingress = ingress.clone();
            let ready = &ready;
            workers.push(scope.spawn(move || {
                let recorder = ingress.attach_ring().unwrap();
                ready.wait();
                for i in 1..=200i64 {
                    assert!(recorder.record(handle, i + (t as i64) * 1000));
                }
            }));
        }
        ready.wait();
        let (first, _) = collector.on_deadline(120_000);
        for w in workers {
            w.join().unwrap();
        }
        let (second, _) = collector.on_deadline(180_000);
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
    let ingress = Arc::new(ObservationIngress::new(3, 128, stats));
    let (mut collector, _) = Collector::new(ingress.clone(), 0);

    let pinned = ingress
        .register_series("pinned_metric", ["p"].into())
        .unwrap();
    let _ = collector.on_deadline(60_000);

    // Fill dynamic slots beyond max_active_series (limit=3, 1 pinned => 2 dynamic allowed).
    for i in 0..5 {
        ingress.report(10 + i, &format!("dyn_a_{i}"), Tags::default());
    }
    collector.drain();
    let snap = ingress.snapshot_stats();
    assert_eq!(snap.active_series, 2);
    assert_eq!(snap.dropped_new_series, 3);

    // Pinned handle still gets its reserved 3rd slot!
    let recorder = ingress.attach_ring().unwrap();
    assert!(recorder.record(pinned, 99));
    collector.drain();
    assert_eq!(ingress.snapshot_stats().active_series, 3);

    // Rotate: inactive dynamic IDs enter 1-window grace period, then reclaim on next rotation.
    let (rows, _) = collector.on_deadline(120_000);
    assert_eq!(rows.len(), 3);

    // Next windows with completely fresh dynamic keys must not exhaust the registry.
    let mut ts = 120_000;
    for round in 0..40 {
        for k in 0..30 {
            ingress.report(1, &format!("rot_{round}_{k}"), Tags::default());
        }
        ts += MINUTE_MS;
        let _ = collector.on_deadline(ts);
    }
    // Pinned handle remains valid and recordable throughout all rotations.
    assert!(recorder.record(pinned, 77));
    ts += MINUTE_MS;
    let (final_rows, _) = collector.on_deadline(ts);
    assert_eq!(final_rows.len(), 1);
    assert_eq!(final_rows[0].key.metric_name, "pinned_metric");
    assert_eq!(final_rows[0].sum, 77);
}

#[test]
fn warm_up_and_newly_registered_dynamic_keys_survive_rotation_grace_period() {
    let stats = Arc::new(StatsCounters::default());
    let ingress = Arc::new(ObservationIngress::new(16, 128, stats));
    let (mut collector, _) = Collector::new(ingress.clone(), 0);

    // 1. Report during warm-up so the producer caches dynamic ID (gen=1).
    ingress.report(10, "warm_key", ["succ"].into());
    collector.drain();
    // Transition Warming -> Recording with an in-flight warm_key sample.
    ingress.report(42, "warm_key", ["succ"].into());
    assert!(rotate_without_drain(&mut collector).is_empty());

    // 2. Register a brand-new dynamic key right between drain() and a Recording rotate_window().
    collector.drain();
    ingress.report(99, "late_key", ["succ"].into());
    let first = rotate_without_drain(&mut collector);
    assert_eq!(first.len(), 1);
    assert_eq!(
        (first[0].key.metric_name.as_str(), first[0].sum),
        ("warm_key", 42)
    );

    // late_key must survive the 1-window grace period and record in the next window with zero loss.
    let (second, _) = collector.on_deadline(180_000);
    assert_eq!(second.len(), 1);
    assert_eq!(
        (second[0].key.metric_name.as_str(), second[0].sum),
        ("late_key", 99)
    );
    assert_eq!(ingress.snapshot_stats().dropped_observations, 0);

    // 3. After one inactive recording rotation, a missed minute + recovery resets the
    // consecutive-inactive streak; late_key (id=1, gen=1) must survive one post-recovery
    // inactive rotation and only be reclaimed after two consecutive inactive recording rotations.
    assert!(collector.on_deadline(240_000).0.is_empty()); // inactive #1 -> sets FLAG_INACTIVE_ONCE
    assert!(collector.on_deadline(360_000).0.is_empty()); // missed 300_000 -> breaks streak, next=420_000
    assert!(collector.on_deadline(420_000).0.is_empty()); // recovering -> recording (no reclaim)
    assert!(collector.on_deadline(480_000).0.is_empty()); // post-recovery inactive #1 -> still valid
    let live_rec = ingress.attach_ring().unwrap();
    assert!(live_rec.try_push(1, 1, 55));
    drop(live_rec);
    let (post_recovery, _) = collector.on_deadline(540_000);
    assert_eq!(post_recovery.len(), 1);
    assert_eq!(
        (
            post_recovery[0].key.metric_name.as_str(),
            post_recovery[0].sum
        ),
        ("late_key", 55)
    );

    // 4. Two consecutive inactive recording rotations reclaim late_key; a stale sample is counted.
    assert!(collector.on_deadline(600_000).0.is_empty());
    assert!(collector.on_deadline(660_000).0.is_empty());
    let stale_rec = ingress.attach_ring().unwrap();
    assert!(stale_rec.try_push(1, 1, 77));
    drop(stale_rec);
    collector.drain();
    assert_eq!(ingress.snapshot_stats().dropped_observations, 1);
}

#[test]
fn mid_window_promotion_to_pinned_does_not_double_count_quota() {
    let stats = Arc::new(StatsCounters::default());
    let ingress = Arc::new(ObservationIngress::new(2, 128, stats));
    let (mut collector, _) = Collector::new(ingress.clone(), 0);
    let _ = collector.on_deadline(60_000);

    // Admit dynamic key A first, then promote A to pinned mid-window WITHOUT sending
    // another sample for A before a new dynamic key B arrives.
    ingress.report(5, "series_a", Tags::default());
    collector.drain();
    let h_a = ingress
        .register_series("series_a", Tags::default())
        .unwrap();
    assert!(h_a.is_valid());

    // Second dynamic key B must still fit in the remaining slot (limit = 2, 1 pinned A + 1 dynamic B).
    ingress.report(7, "series_b", Tags::default());
    collector.drain();
    let snap = ingress.snapshot_stats();
    assert_eq!((snap.active_series, snap.dropped_new_series), (2, 0));
}

#[test]
fn concurrent_dynamic_registration_while_draining_loses_zero_samples() {
    let stats = Arc::new(StatsCounters::default());
    let ingress = Arc::new(ObservationIngress::new(64, 1024, stats));
    let (mut collector, _) = Collector::new(ingress.clone(), 0);
    let _ = collector.on_deadline(60_000);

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
        let drainer = scope.spawn(move || {
            while !done_c.load(Ordering::Acquire) {
                collector.drain();
                thread::yield_now();
            }
            collector.on_deadline(120_000).0
        });
        for p in producers {
            p.join().unwrap();
        }
        done.store(true, Ordering::Release);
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
    let ingress = Arc::new(ObservationIngress::new(8, 4, stats));
    let (mut collector, _) = Collector::new(ingress.clone(), 0);
    let h = ingress.register_series("m", Tags::default()).unwrap();
    let _ = collector.on_deadline(60_000);

    {
        let rec = ingress.attach_ring().unwrap();
        assert!(!rec.record(h, -5)); // 1 invalid
        for _ in 0..4 {
            assert!(rec.record(h, 10));
        }
        assert!(!rec.record(h, 10)); // 1 queue full
        assert!(!rec.record(h, 10)); // 2 queue full
        let live = ingress.snapshot_stats();
        assert_eq!(
            (live.invalid_intervals, live.dropped_queue_full_observations),
            (1, 2)
        );
    } // rec drops -> retires ring

    collector.drain();
    let after = ingress.snapshot_stats();
    assert_eq!(
        (
            after.accepted_observations,
            after.invalid_intervals,
            after.dropped_queue_full_observations
        ),
        (4, 1, 2)
    );

    // Late drop after ingress & collector are dropped must remain safe.
    let late_rec = ingress.attach_ring().unwrap();
    drop(collector);
    drop(ingress);
    assert!(!late_rec.record(h, 1));
    drop(late_rec);
}

#[test]
fn warms_recovers_and_flushes_only_a_completed_minute_on_stop() {
    for (stop_at, flushed) in [(419_999, 0usize), (420_000, 1usize)] {
        let stats = Arc::new(StatsCounters::default());
        let ingress = Arc::new(ObservationIngress::new(
            2000,
            DEFAULT_SPSC_RING_CAPACITY,
            stats,
        ));
        let (mut collector, initial_wait) = Collector::new(ingress.clone(), 30_000);
        assert_eq!(initial_wait, Duration::from_millis(30_000));
        let record = |value| ingress.report(value, "request", Tags::default());

        record(10);
        // Missed even the first boundary (60_000 observed at 120_000 -> next boundary 180_000).
        assert!(collector.on_deadline(120_000).0.is_empty());
        record(10);
        assert_eq!(ingress.snapshot_stats(), ReporterStats::default());

        // Open first recording window [180_000, 240_000).
        assert!(collector.on_deadline(180_000).0.is_empty());
        record(20);
        assert_eq!(ingress.snapshot_stats().accepted_observations, 0);

        // Miss [180_000, 240_000) (observed at 300_000 -> next boundary 360_000).
        assert!(collector.on_deadline(300_000).0.is_empty());
        record(5); // Waiting for recovery.
        collector.drain();
        assert_eq!(
            ingress.snapshot_stats().dropped_partial_window_observations,
            2
        );

        // Recover into [360_000, 420_000).
        assert!(collector.on_deadline(360_000).0.is_empty());
        record(30);
        // Check the two sides of the 420_000 boundary to millisecond precision.
        let rows = collector.finish(stop_at);
        assert_eq!(rows.len(), flushed);
        let s = ingress.snapshot_stats();
        assert_eq!(s.accepted_observations, 2);
        assert_eq!(s.dropped_partial_window_observations, 3 - flushed as u64);
        assert_eq!(s.active_series, 0);
    }
}

#[test]
fn blocked_collector_accounts_for_all_32_producers_at_capacity() {
    let stats = Arc::new(StatsCounters::default());
    let ingress = Arc::new(ObservationIngress::new(2000, 1024, stats));
    let (mut collector, _) = Collector::new(ingress.clone(), 0);
    let _ = collector.on_deadline(60_000);

    thread::scope(|scope| {
        for _ in 0..32 {
            let q = &ingress;
            scope.spawn(move || {
                for _ in 0..10_000 {
                    q.report(7, "hot", ["succ"].into());
                }
            });
        }
    });
    let before = ingress.snapshot_stats();
    assert_eq!(before.accepted_observations, 0);
    assert!(before.dropped_queue_full_observations > 0);

    let (rows, _) = collector.on_deadline(120_000);
    let s = ingress.snapshot_stats();
    assert_eq!(
        s.accepted_observations + s.dropped_queue_full_observations,
        320_000
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].count as u64, s.accepted_observations);
    assert_eq!(rows[0].sum, 7 * rows[0].count);
}

#[test]
fn next_boundary_and_collector_handle_early_wake_slew_cap_and_missed_minute() {
    assert_eq!(next_minute_ms(30_250), 60_000);
    assert_eq!(next_minute_ms(60_000), 120_000);

    let stats = Arc::new(StatsCounters::default());
    let ingress = Arc::new(ObservationIngress::new(8, 128, stats));
    let (mut collector, initial_wait) = Collector::new(ingress.clone(), 30_250);
    assert_eq!(initial_wait, Duration::from_millis(29_750));

    let (open_rows, wait) = collector.on_deadline(60_000);
    assert!(open_rows.is_empty());
    assert_eq!(wait, Duration::from_millis(60_000));

    ingress.report(7, "win1", Tags::default());

    // Early wake 1 ms before nominal 120_000 boundary must flush win1 once and schedule
    // next boundary at 180_000 (~60 s away), NOT reschedule 120_000 1 ms away.
    let (rows, wait) = collector.on_deadline(119_999);
    assert_eq!(wait, Duration::from_millis(60_001));
    assert_eq!(rows.len(), 1);
    assert_eq!(
        (
            rows[0].key.metric_name.as_str(),
            rows[0].timestamp_ms_utc,
            rows[0].sum
        ),
        ("win1", 60_000, 7)
    );

    // Larger early slew caps wait at MINUTE_MS + MAX_EARLY_SLEW_MS.
    assert_eq!(
        next_boundary_after(120_000, 117_000),
        (180_000, (MINUTE_MS + MAX_EARLY_SLEW_MS) as u64)
    );

    // Missed full minute (next_boundary=180_000 observed at 240_000) discards active window
    // and drops samples during recovery.
    ingress.report(11, "missed", Tags::default());
    let (missed_rows, wait) = collector.on_deadline(240_000);
    assert!(missed_rows.is_empty());
    assert_eq!(wait, Duration::from_millis(60_000));
    assert_eq!(
        ingress.snapshot_stats().dropped_partial_window_observations,
        1
    );
    ingress.report(13, "during-recovery", Tags::default());
    collector.drain();
    assert_eq!(
        ingress.snapshot_stats().dropped_partial_window_observations,
        2
    );

    // Recover into [300_000, 360_000), then stop at 300_005: must NOT flush partial window.
    assert!(collector.on_deadline(300_000).0.is_empty());
    ingress.report(19, "win2", Tags::default());
    assert!(collector.finish(300_005).is_empty());
    assert_eq!(
        ingress.snapshot_stats().dropped_partial_window_observations,
        3
    );
}
