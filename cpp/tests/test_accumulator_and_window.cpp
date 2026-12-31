#include "collector.h"
#include "test_support.h"

#include <atomic>
#include <limits>
#include <thread>
#include <vector>

using namespace report_api;
using namespace report_api::detail;

namespace {

void HistogramBounds() {
  Accumulator acc;
  const SeriesKey key{"user_req", {"succ"}};
  CHECK(acc.Observe(0).recorded);
  auto row = acc.Snapshot(key, 60'000);
  CHECK(row.count == 1 && row.sum == 0 && row.min == 0 && row.max == 0);
  CHECK(row.p50 == 1 && row.p99 == 1 && row.p995 == 1);
  for (int64_t value : {10, 20, 30, 100'000'001}) {
    const auto result = acc.Observe(value);
    CHECK(result.recorded && result.overflow == (value > 100'000'000));
  }
  row = acc.Snapshot(key, 60'000);
  CHECK(row.count == 5 && row.sum == 100'000'061 && row.max == 100'000'001);
  CHECK(row.histogram_overflow_count == 1 && row.timestamp_ms_utc == 60'000);
  // The capped sample still contributes the top HDR bucket's upper bound.
  CHECK(row.p50 == 20 && row.p99 == 100'139'007 && row.p995 == 100'139'007);

  Accumulator bounds;
  CHECK(!bounds.Observe(1).overflow);
  CHECK(!bounds.Observe(100'000'000).overflow);
  const auto max = std::numeric_limits<int64_t>::max();
  const auto result = bounds.Observe(max);
  CHECK(result.recorded && result.overflow && result.sum_overflow);
  row = bounds.Snapshot(key, 0);
  CHECK(row.sum == max && row.count == 3 && row.min == 1 && row.max == max);
}

void WindowAdmissionAndDiscard() {
  StatsCounters stats;
  ObservationIngress ingress(4, kDefaultSpscRingCapacity, stats);
  Collector collector(ingress);
  const SeriesKey a{"request", {"ok", "", "", "", "a"}};
  const SeriesKey b{"request", {"ok", "", "", "", "b"}};
  const SeriesKey c{"request", {"zz"}};
  const SeriesKey d{"response", {"aa"}};
  const SeriesKey next{"other", {}};
  collector.Drain();
  CHECK(collector.RotateWindow(60'000).empty());
  for (const auto& key : {d, b, c, a}) ingress.Push(3, key.metric_name, key.tags);
  collector.Drain();
  for (int i = 0; i < 2; ++i) ingress.Push(3, next.metric_name, next.tags);
  for (int64_t value : {0, 10}) ingress.Push(value, a.metric_name, a.tags);
  collector.Drain();
  auto rows = collector.RotateWindow(120'000);
  CHECK(rows.size() == 4);
  CHECK(rows[0].key == a && rows[1].key == b && rows[2].key == c && rows[3].key == d);
  CHECK(rows[0].timestamp_ms_utc == 60'000 && rows[0].count == 3 && rows[0].sum == 13);
  CHECK(rows[0].min == 0 && rows[0].max == 10 && rows[0].p50 == 3 && rows[0].p99 == 10);
  ingress.Push(std::numeric_limits<int64_t>::max(), next.metric_name, next.tags);
  ingress.Push(1, next.metric_name, next.tags);
  ingress.Push(0, next.metric_name, next.tags);
  collector.Drain();
  collector.DiscardWindow();
  const auto snapshot = ingress.SnapshotStats();
  CHECK(snapshot.dropped_partial_window_observations == 3 && snapshot.active_series == 0);
  CHECK(snapshot.accepted_observations == 9 && snapshot.dropped_new_series == 2);
  CHECK(snapshot.histogram_overflows == 1 && snapshot.sum_overflows == 1);
}

void ConcurrentAdmissionAndUpdates() {
  StatsCounters stats;
  ObservationIngress ingress(4, kDefaultSpscRingCapacity, stats);
  Collector collector(ingress);
  const SeriesKey hot{"hot", {}};
  collector.Drain();
  collector.RotateWindow(0);
  ingress.Push(7, hot.metric_name, hot.tags);
  collector.Drain();
  constexpr int workers = 12;
  constexpr int per_worker = 1'000;
  std::vector<std::thread> threads;
  std::atomic<int> ready{0};
  for (int i = 0; i < workers; ++i) {
    threads.emplace_back([&, i] {
      const SeriesKey cold{"cold", {std::to_string(i)}};
      ++ready;
      while (ready != workers) std::this_thread::yield();
      ingress.Push(1, cold.metric_name, cold.tags);
      for (int n = 0; n < per_worker; ++n) ingress.Push(7, hot.metric_name, hot.tags);
    });
  }
  for (auto& thread : threads) thread.join();
  collector.Drain();
  const auto snapshot = ingress.SnapshotStats();
  CHECK(snapshot.active_series == 4 && snapshot.dropped_new_series == workers - 3);
  const auto rows = collector.RotateWindow(60'000);
  CHECK(rows.size() == 4 && rows.back().key == hot);
  CHECK(rows.back().count == 1 + workers * per_worker && rows.back().sum == 7 * rows.back().count);
  CHECK(snapshot.accepted_observations == static_cast<uint64_t>(rows.back().count + 3));
}

void ReportsAcrossRotationAndDiscard() {
  StatsCounters stats;
  ObservationIngress ingress(1, kDefaultSpscRingCapacity, stats);
  Collector collector(ingress);
  collector.Drain();
  collector.RotateWindow(0);
  const SeriesKey key{"hot", {}};
  constexpr int workers = 4;
  constexpr int per_worker = 4'000;
  std::vector<std::thread> threads;
  std::atomic<int> ready{0};
  for (int i = 0; i < workers; ++i) {
    threads.emplace_back([&] {
      ++ready;
      while (ready != workers) std::this_thread::yield();
      for (int n = 0; n < per_worker; ++n) ingress.Push(7, key.metric_name, key.tags);
    });
  }
  while (ready != workers) std::this_thread::yield();
  int64_t flushed = 0;
  auto rotate = [&](int64_t boundary) {
    collector.Drain();
    for (const auto& row : collector.RotateWindow(boundary)) {
      CHECK(row.key == key && row.sum == row.count * 7);
      flushed += row.count;
    }
  };
  for (int i = 1; i < 30; ++i) {
    if (i % 2 == 0) {
      collector.Drain();
      collector.MissWindow();
    }
    rotate(i * 60'000);
  }
  for (auto& thread : threads) thread.join();
  rotate(30 * 60'000);
  const auto snapshot = ingress.SnapshotStats();
  CHECK(snapshot.dropped_queue_full_observations == 0);
  CHECK(flushed + snapshot.dropped_partial_window_observations == workers * per_worker);
}

void HandleAndLegacyShareSeriesSlot() {
  StatsCounters stats;
  ObservationIngress ingress(4, 16, stats);
  Collector collector(ingress);
  collector.RotateWindow(60'000);

  SeriesHandle h{};
  CHECK_OK(ingress.RegisterSeries("mem_mb", {"node1"}, &h));
  std::shared_ptr<SpscRing> ring;
  CHECK_OK(ingress.AttachRing(&ring));

  // Push via handle and legacy Push for the exact same (metric, tags): must merge into one row.
  CHECK(ring->TryPush(h.id, 128));
  CHECK(ring->TryPush(h.id, 256));
  CHECK(ingress.Push(512, "mem_mb", {"node1"}));
  ring->Retire();

  collector.Drain();
  const auto rows = collector.RotateWindow(120'000);
  CHECK(rows.size() == 1);
  CHECK(rows[0].key.metric_name == "mem_mb" && rows[0].key.tags[0] == "node1");
  CHECK(rows[0].count == 3 && rows[0].sum == 128 + 256 + 512);
  CHECK(rows[0].min == 128 && rows[0].max == 512);
}

void ConcurrentDynamicRegistrationWhileDraining() {
  StatsCounters stats;
  ObservationIngress ingress(512, kDefaultSpscRingCapacity, stats);
  Collector collector(ingress);
  collector.RotateWindow(60'000);

  std::atomic<bool> done{false};
  constexpr int workers = 4;
  constexpr int keys_per_worker = 64;
  std::thread consumer([&] {
    while (!done.load(std::memory_order_acquire)) {
      collector.Drain();
    }
    collector.Drain();
  });

  std::vector<std::thread> producers;
  for (int w = 0; w < workers; ++w) {
    producers.emplace_back([&, w] {
      for (int k = 0; k < keys_per_worker; ++k) {
        CHECK(ingress.Push(5, "dyn_" + std::to_string(w) + "_" + std::to_string(k), {"t"}));
      }
    });
  }
  for (auto& t : producers) t.join();
  done.store(true, std::memory_order_release);
  consumer.join();

  const auto rows = collector.RotateWindow(120'000);
  CHECK(rows.size() == workers * keys_per_worker);
  CHECK(ingress.SnapshotStats().accepted_observations == workers * keys_per_worker);
}

void DynamicIdReclamationAcrossWindows() {
  StatsCounters stats;
  // registry_capacity_ = max(4 * 4, 1024) = 1024. Submit 1,200 unique dynamic keys across
  // 300 windows (4 per window) to prove inactive dynamic IDs are reclaimed and reused.
  ObservationIngress ingress(4, kDefaultSpscRingCapacity, stats);
  Collector collector(ingress);
  collector.RotateWindow(60'000);

  int64_t ts = 60'000;
  for (int w = 0; w < 300; ++w) {
    for (int k = 0; k < 4; ++k) {
      CHECK(ingress.Push(10 + k, "dyn_w" + std::to_string(w) + "_k" + std::to_string(k), {"v"}));
    }
    collector.Drain();
    ts += 60'000;
    const auto rows = collector.RotateWindow(ts);
    CHECK(rows.size() == 4);
  }
  const auto snapshot = ingress.SnapshotStats();
  CHECK(snapshot.accepted_observations == 300 * 4);
  CHECK(snapshot.dropped_new_series == 0);
}

void PinnedHandlesProtectedFromDynamicFlood() {
  StatsCounters stats;
  ObservationIngress ingress(4, kDefaultSpscRingCapacity, stats);
  Collector collector(ingress);
  collector.RotateWindow(60'000);

  SeriesHandle h1{}, h2{};
  CHECK_OK(ingress.RegisterSeries("pinned_a", {"p"}, &h1));
  CHECK_OK(ingress.RegisterSeries("pinned_b", {"p"}, &h2));
  std::shared_ptr<SpscRing> ring;
  CHECK_OK(ingress.AttachRing(&ring));

  // Flood 10 dynamic Report() keys before pinned handles submit: only 2 dynamic slots may be used.
  for (int i = 0; i < 10; ++i) {
    CHECK(ingress.Push(1, "noise_" + std::to_string(i), {"d"}));
  }
  collector.Drain();
  CHECK(ingress.SnapshotStats().active_series == 2);
  CHECK(ingress.SnapshotStats().dropped_new_series == 8);

  // Both pre-registered pinned handles must still be admitted cleanly.
  CHECK(ring->TryPush(h1.id, 100));
  CHECK(ring->TryPush(h2.id, 200));
  ring->Retire();
  collector.Drain();

  const auto rows = collector.RotateWindow(120'000);
  CHECK(rows.size() == 4);
  bool saw_a = false, saw_b = false;
  for (const auto& r : rows) {
    if (r.key.metric_name == "pinned_a" && r.sum == 100) saw_a = true;
    if (r.key.metric_name == "pinned_b" && r.sum == 200) saw_b = true;
  }
  CHECK(saw_a && saw_b);
}

void WarmUpAndLateDynamicKeysSurviveRotationGracePeriod() {
  StatsCounters stats;
  ObservationIngress ingress(16, 128, stats);
  Collector collector(ingress);

  // 1. Report during warm-up so the producer caches dynamic ID (gen=1).
  CHECK(ingress.Push(10, "warm_key", {"succ"}));
  collector.Drain();
  // In-flight sample pushed right across the warming -> recording transition.
  CHECK(ingress.Push(42, "warm_key", {"succ"}));
  CHECK(collector.RotateWindow(60'000).empty());

  // 2. Register a brand-new dynamic key right between Drain() and a recording RotateWindow().
  collector.Drain();
  CHECK(ingress.Push(99, "late_key", {"succ"}));
  const auto first = collector.RotateWindow(120'000);
  CHECK(first.size() == 1);
  CHECK(first[0].key.metric_name == "warm_key" && first[0].sum == 42);

  // late_key must survive the 1-window grace period and record in the next window with zero loss.
  collector.Drain();
  const auto second = collector.RotateWindow(180'000);
  CHECK(second.size() == 1);
  CHECK(second[0].key.metric_name == "late_key" && second[0].sum == 99);
  CHECK(ingress.SnapshotStats().dropped_observations == 0);

  // 3. After one inactive recording rotation, a missed minute + recovery resets the
  // consecutive-inactive streak; late_key must survive one post-recovery inactive rotation
  // and only be reclaimed after two consecutive inactive recording rotations.
  CHECK(collector.RotateWindow(240'000).empty());  // inactive #1 -> sets kFlagInactiveOnce
  collector.MissWindow();                           // breaks consecutive recording streak
  CHECK(collector.RotateWindow(300'000).empty());  // recovering -> recording (no reclaim)
  CHECK(collector.RotateWindow(360'000).empty());  // post-recovery inactive #1 -> still valid
  std::shared_ptr<SpscRing> live_ring;
  CHECK_OK(ingress.AttachRing(&live_ring));
  CHECK(live_ring->TryPush(/*series_id=*/1, 55, /*generation=*/1));
  live_ring->Retire();
  collector.Drain();
  const auto post_recovery = collector.RotateWindow(420'000);
  CHECK(post_recovery.size() == 1 && post_recovery[0].key.metric_name == "late_key" &&
        post_recovery[0].sum == 55);

  // 4. After two consecutive inactive recording rotations, late_key (id=1, gen=1) is reclaimed;
  // a stale-generation dynamic sample must be counted in dropped_observations rather than vanished.
  CHECK(collector.RotateWindow(480'000).empty());
  CHECK(collector.RotateWindow(540'000).empty());
  std::shared_ptr<SpscRing> ring;
  CHECK_OK(ingress.AttachRing(&ring));
  CHECK(ring->TryPush(/*series_id=*/1, 77, /*generation=*/1));
  ring->Retire();
  collector.Drain();
  CHECK(ingress.SnapshotStats().dropped_observations == 1);
}

void MidWindowPromotionToPinnedDoesNotDoubleCountQuota() {
  StatsCounters stats;
  ObservationIngress ingress(2, 128, stats);
  Collector collector(ingress);
  collector.RotateWindow(60'000);

  // Admit dynamic key A first, then promote A to pinned mid-window without sending
  // another sample for A before dynamic key B arrives.
  CHECK(ingress.Push(5, "series_a", {}));
  collector.Drain();
  SeriesHandle h_a{};
  CHECK_OK(ingress.RegisterSeries("series_a", {}, &h_a));
  CHECK(h_a.valid());

  // Second dynamic key B must still fit in the remaining slot (limit = 2: 1 pinned A + 1 dynamic B).
  CHECK(ingress.Push(7, "series_b", {}));
  collector.Drain();
  const auto snap = ingress.SnapshotStats();
  CHECK(snap.active_series == 2 && snap.dropped_new_series == 0);
}

void NextBoundaryAndCollectorRules() {
  // 1. Aligns to the next UTC minute boundary.
  CHECK(NextMinuteMs(30'250) == 60'000 && NextMinuteMs(60'000) == 120'000);

  // 2. Normal boundary open -> record -> rotate.
  StatsCounters stats;
  ObservationIngress ingress(8, 128, stats);
  Collector collector(ingress);
  auto next = NextBoundaryAfter(60'000, 60'000);
  CHECK(next.boundary_ms == 120'000 && next.wait_ms == 60'000);
  collector.Drain();
  CHECK(collector.RotateWindow(60'000).empty());

  CHECK(ingress.Push(7, "win1", {}));

  // 3. Early steady-timer wake 1 ms before nominal boundary must advance next boundary
  // to 180'000 (~60 s away) instead of rescheduling 120'000 1 ms away.
  next = NextBoundaryAfter(120'000, 119'999);
  CHECK(next.boundary_ms == 180'000 && next.wait_ms == 60'001);
  collector.Drain();
  auto rows = collector.RotateWindow(120'000);
  CHECK(rows.size() == 1 && rows[0].key.metric_name == "win1" &&
        rows[0].timestamp_ms_utc == 60'000 && rows[0].sum == 7);

  // 4. Larger early wall-clock slew caps wait_ms at kMinuteMs + kMaxEarlySlewMs.
  const auto slewed = NextBoundaryAfter(120'000, 117'000);
  CHECK(slewed.boundary_ms == 180'000 && slewed.wait_ms == kMinuteMs + kMaxEarlySlewMs);

  // 5. Missed full minute discards active window and drops samples during recovering.
  CHECK(ingress.Push(11, "missed", {}));
  next = NextBoundaryAfter(180'000, 240'000);
  CHECK(next.boundary_ms == 300'000 && next.wait_ms == 60'000);
  collector.Drain();
  collector.MissWindow();
  CHECK(ingress.SnapshotStats().dropped_partial_window_observations == 1);
  CHECK(ingress.Push(13, "during-recovery", {}));
  collector.Drain();
  CHECK(ingress.SnapshotStats().dropped_partial_window_observations == 2);
}

}  // namespace

int main() {
  HistogramBounds();
  WindowAdmissionAndDiscard();
  ConcurrentAdmissionAndUpdates();
  ReportsAcrossRotationAndDiscard();
  HandleAndLegacyShareSeriesSlot();
  ConcurrentDynamicRegistrationWhileDraining();
  DynamicIdReclamationAcrossWindows();
  PinnedHandlesProtectedFromDynamicFlood();
  WarmUpAndLateDynamicKeysSurviveRotationGracePeriod();
  MidWindowPromotionToPinnedDoesNotDoubleCountQuota();
  NextBoundaryAndCollectorRules();
}
