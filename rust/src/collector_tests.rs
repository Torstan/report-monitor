use crate::collector::{
    next_boundary_after, next_minute_ms, Collector, MAX_EARLY_SLEW_MS, MINUTE_MS,
};
use crate::ingress::ObservationIngress;
use crate::stats::StatsCounters;
use crate::types::{Tags, DEFAULT_SPSC_RING_CAPACITY};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;

#[test]
fn concurrent_thread_recorder_submissions_across_rotation_belong_to_exactly_one_minute() {
    let stats = Arc::new(StatsCounters::default());
    let ingress = Arc::new(ObservationIngress::new(
        16,
        DEFAULT_SPSC_RING_CAPACITY,
        stats,
    ));
    let mut collector = Collector::new(ingress.clone());
    let handle = ingress.register_series("hot", Tags::default()).unwrap();

    collector.drain();
    let _ = collector.rotate_window(60_000);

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
        collector.drain();
        let first = collector.rotate_window(120_000);
        for w in workers {
            w.join().unwrap();
        }
        collector.drain();
        let second = collector.rotate_window(180_000);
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
    let mut collector = Collector::new(ingress.clone());

    let pinned = ingress
        .register_series("pinned_metric", ["p"].into())
        .unwrap();
    let _ = collector.rotate_window(60_000);

    // Fill dynamic slots beyond max_active_series (limit=3, 1 pinned => 2 dynamic allowed).
    for i in 0..5 {
        ingress.report(10 + i, &format!("dyn_a_{i}"), Tags::default());
    }
    collector.drain();
    let snap = ingress.snapshot_stats();
    assert_eq!(snap.active_series, 2);
    assert_eq!(snap.dropped_new_series, 3);

    // Pinned handle still gets its reserved 3rd slot!
    let prod = ingress.attach_ring().unwrap();
    assert!(prod.try_push(pinned.id, 99, 0));
    collector.drain();
    assert_eq!(ingress.snapshot_stats().active_series, 3);

    // Rotate: inactive dynamic IDs enter 1-window grace period, then reclaim on next rotation.
    let rows = collector.rotate_window(120_000);
    assert_eq!(rows.len(), 3);

    // Next windows with completely fresh dynamic keys must not exhaust the registry.
    for round in 0..40 {
        for k in 0..30 {
            ingress.report(1, &format!("rot_{round}_{k}"), Tags::default());
        }
        collector.drain();
        let _ = collector.rotate_window(180_000 + round * 60_000);
    }
    // Pinned handle remains valid and recordable throughout all rotations.
    assert!(prod.try_push(pinned.id, 77, 0));
    collector.drain();
    let final_rows = collector.rotate_window(3_000_000);
    assert_eq!(final_rows.len(), 1);
    assert_eq!(final_rows[0].key.metric_name, "pinned_metric");
    assert_eq!(final_rows[0].sum, 77);
}

#[test]
fn warm_up_and_newly_registered_dynamic_keys_survive_rotation_grace_period() {
    let stats = Arc::new(StatsCounters::default());
    let ingress = Arc::new(ObservationIngress::new(16, 128, stats));
    let mut collector = Collector::new(ingress.clone());

    // 1. Report during warm-up so the producer caches dynamic ID (gen=1).
    ingress.report(10, "warm_key", ["succ"].into());
    collector.drain();
    // Transition Warming -> Recording with an in-flight warm_key sample.
    ingress.report(42, "warm_key", ["succ"].into());
    assert!(collector.rotate_window(60_000).is_empty());

    // 2. Register a brand-new dynamic key right between drain() and a Recording rotate_window().
    collector.drain();
    ingress.report(99, "late_key", ["succ"].into());
    let first = collector.rotate_window(120_000);
    assert_eq!(first.len(), 1);
    assert_eq!(
        (first[0].key.metric_name.as_str(), first[0].sum),
        ("warm_key", 42)
    );

    // late_key must survive the 1-window grace period and record in the next window with zero loss.
    collector.drain();
    let second = collector.rotate_window(180_000);
    assert_eq!(second.len(), 1);
    assert_eq!(
        (second[0].key.metric_name.as_str(), second[0].sum),
        ("late_key", 99)
    );
    assert_eq!(ingress.snapshot_stats().dropped_observations, 0);

    // 3. After one inactive recording rotation, a missed minute + recovery resets the
    // consecutive-inactive streak; late_key (id=1, gen=1) must survive one post-recovery
    // inactive rotation and only be reclaimed after two consecutive inactive recording rotations.
    assert!(collector.rotate_window(240_000).is_empty()); // inactive #1 -> sets FLAG_INACTIVE_ONCE
    collector.drain();
    collector.miss_window();
    assert!(collector.rotate_window(360_000).is_empty()); // recovering -> recording (no reclaim)
    assert!(collector.rotate_window(420_000).is_empty()); // post-recovery inactive #1 -> still valid
    let live_prod = ingress.attach_ring().unwrap();
    assert!(live_prod.try_push(1, 55, 1));
    drop(live_prod);
    collector.drain();
    let post_recovery = collector.rotate_window(480_000);
    assert_eq!(post_recovery.len(), 1);
    assert_eq!(
        (
            post_recovery[0].key.metric_name.as_str(),
            post_recovery[0].sum
        ),
        ("late_key", 55)
    );

    // 4. Two consecutive inactive recording rotations reclaim late_key; a stale sample is counted.
    assert!(collector.rotate_window(540_000).is_empty());
    assert!(collector.rotate_window(600_000).is_empty());
    let stale_prod = ingress.attach_ring().unwrap();
    assert!(stale_prod.try_push(1, 77, 1));
    drop(stale_prod);
    collector.drain();
    assert_eq!(ingress.snapshot_stats().dropped_observations, 1);
}

#[test]
fn mid_window_promotion_to_pinned_does_not_double_count_quota() {
    let stats = Arc::new(StatsCounters::default());
    let ingress = Arc::new(ObservationIngress::new(2, 128, stats));
    let mut collector = Collector::new(ingress.clone());
    let _ = collector.rotate_window(60_000);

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
    let mut collector = Collector::new(ingress.clone());
    let _ = collector.rotate_window(60_000);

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
            collector.drain();
            collector.rotate_window(120_000)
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
    let mut collector = Collector::new(ingress.clone());
    let h = ingress.register_series("m", Tags::default()).unwrap();
    let _ = collector.rotate_window(60_000);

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
    let late_prod = ingress.attach_ring().unwrap();
    drop(collector);
    drop(ingress);
    assert!(!late_prod.try_push(h.id, 1, 0));
    drop(late_prod);
}

#[test]
fn next_boundary_and_collector_handle_early_wake_slew_cap_and_missed_minute() {
    assert_eq!(next_minute_ms(30_250), 60_000);
    assert_eq!(next_minute_ms(60_000), 120_000);

    let stats = Arc::new(StatsCounters::default());
    let ingress = Arc::new(ObservationIngress::new(8, 128, stats));
    let mut collector = Collector::new(ingress.clone());

    assert_eq!(next_boundary_after(60_000, 60_000), (120_000, 60_000));
    collector.drain();
    assert!(collector.rotate_window(60_000).is_empty());

    ingress.report(7, "win1", Tags::default());

    // Early wake 1 ms before nominal boundary advances next boundary to 180_000 (~60 s away)
    // instead of rescheduling 120_000 1 ms away.
    assert_eq!(next_boundary_after(120_000, 119_999), (180_000, 60_001));
    collector.drain();
    let rows = collector.rotate_window(120_000);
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

    // Missed full minute discards active window and drops samples during recovery.
    ingress.report(11, "missed", Tags::default());
    assert_eq!(next_boundary_after(180_000, 240_000), (300_000, 60_000));
    collector.drain();
    collector.miss_window();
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
}
