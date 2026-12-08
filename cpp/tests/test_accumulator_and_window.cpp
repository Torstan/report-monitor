#include "observation_ingress.h"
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
  WindowManager windows(4, stats);
  ObservationIngress ingress(stats);
  const SeriesKey a{"request", {"ok", "", "", "", "a"}};
  const SeriesKey b{"request", {"ok", "", "", "", "b"}};
  const SeriesKey c{"request", {"zz"}};
  const SeriesKey d{"response", {"aa"}};
  const SeriesKey next{"other", {}};
  ingress.Cut(ObservationIngress::Phase::recording, windows);
  CHECK(windows.Rotate(60'000).empty());
  for (const auto& key : {d, b, c, a}) ingress.Push(3, key.metric_name, key.tags);
  ingress.Drain(windows);
  for (int i = 0; i < 2; ++i) ingress.Push(3, next.metric_name, next.tags);
  for (int64_t value : {0, 10}) ingress.Push(value, a.metric_name, a.tags);
  ingress.Cut(ObservationIngress::Phase::recording, windows);
  auto rows = windows.Rotate(120'000);
  CHECK(rows.size() == 4);
  CHECK(rows[0].key == a && rows[1].key == b && rows[2].key == c && rows[3].key == d);
  CHECK(rows[0].timestamp_ms_utc == 60'000 && rows[0].count == 3 && rows[0].sum == 13);
  CHECK(rows[0].min == 0 && rows[0].max == 10 && rows[0].p50 == 3 && rows[0].p99 == 10);
  ingress.Push(std::numeric_limits<int64_t>::max(), next.metric_name, next.tags);
  ingress.Push(1, next.metric_name, next.tags);
  ingress.Push(0, next.metric_name, next.tags);
  ingress.Cut(ObservationIngress::Phase::stopped, windows);
  windows.Discard();
  const auto snapshot = stats.Snapshot();
  CHECK(snapshot.dropped_partial_window_observations == 3 && snapshot.active_series == 0);
  CHECK(snapshot.accepted_observations == 9 && snapshot.dropped_new_series == 2);
  CHECK(snapshot.histogram_overflows == 1 && snapshot.sum_overflows == 1);
}

void ConcurrentAdmissionAndUpdates() {
  StatsCounters stats;
  WindowManager windows(4, stats);
  ObservationIngress ingress(stats);
  const SeriesKey hot{"hot", {}};
  ingress.Cut(ObservationIngress::Phase::recording, windows);
  windows.Rotate(0);
  ingress.Push(7, hot.metric_name, hot.tags);
  ingress.Drain(windows);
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
  ingress.Cut(ObservationIngress::Phase::recording, windows);
  const auto snapshot = stats.Snapshot();
  CHECK(snapshot.active_series == 4 && snapshot.dropped_new_series == workers - 3);
  const auto rows = windows.Rotate(60'000);
  CHECK(rows.size() == 4 && rows.back().key == hot);
  CHECK(rows.back().count == 1 + workers * per_worker && rows.back().sum == 7 * rows.back().count);
  CHECK(snapshot.accepted_observations == static_cast<uint64_t>(rows.back().count + 3));
}

void ReportsAcrossRotationAndDiscard() {
  StatsCounters stats;
  WindowManager windows(1, stats);
  ObservationIngress ingress(stats);
  ingress.Cut(ObservationIngress::Phase::recording, windows);
  windows.Rotate(0);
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
    ingress.Cut(ObservationIngress::Phase::recording, windows);
    for (const auto& row : windows.Rotate(boundary)) {
      CHECK(row.key == key && row.sum == row.count * 7);
      flushed += row.count;
    }
  };
  for (int i = 1; i < 30; ++i) {
    if (i % 2 == 0) {
      ingress.Cut(ObservationIngress::Phase::recovering, windows);
      windows.Discard();
    }
    rotate(i * 60'000);
  }
  for (auto& thread : threads) thread.join();
  rotate(30 * 60'000);
  CHECK(flushed + stats.Snapshot().dropped_partial_window_observations == workers * per_worker);
}

}  // namespace

int main() {
  HistogramBounds();
  WindowAdmissionAndDiscard();
  ConcurrentAdmissionAndUpdates();
  ReportsAcrossRotationAndDiscard();
}
