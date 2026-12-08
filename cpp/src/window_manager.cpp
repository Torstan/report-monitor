#include "window_manager.h"

#include <algorithm>

namespace report_api::detail {

void WindowManager::Record(const SeriesKey& key, const int64_t* first, const int64_t* last) {
    auto found = series_.find(key);
    if (found == series_.end()) {
        if (series_.size() == max_active_series_) {
            stats_.dropped_new_series.fetch_add(last - first);
            return;
        }
        while (found == series_.end()) {
            try {
                found = series_.try_emplace(key).first;
            } catch (const std::bad_alloc&) {
                // A failed admission drops this sample. The next sample can still admit the key.
                ++stats_.dropped_observations;
                if (++first == last) return;
            }
        }
        stats_.active_series.store(series_.size());
    }
    uint64_t accepted = 0, overflows = 0, sum_overflows = 0;
    for (auto value = first; value != last; ++value) {
        const auto result = found->second.Observe(*value);
        accepted += result.recorded;
        overflows += result.overflow;
        sum_overflows += result.sum_overflow;
    }
    stats_.accepted_observations.fetch_add(accepted);
    const auto dropped = static_cast<uint64_t>(last - first) - accepted;
    if (dropped) stats_.dropped_observations.fetch_add(dropped);
    if (overflows) stats_.histogram_overflows.fetch_add(overflows);
    if (sum_overflows) stats_.sum_overflows.fetch_add(sum_overflows);
}

std::vector<MetricRow> WindowManager::Rotate(int64_t boundary_ms_utc) {
    std::vector<MetricRow> rows;
    rows.reserve(series_.size());
    for (const auto& [key, series] : series_) rows.push_back(series.Snapshot(key, timestamp_ms_utc_));
    std::sort(rows.begin(), rows.end(), [](const auto& a, const auto& b) { return a.key < b.key; });
    series_.clear();
    stats_.active_series.store(0);
    timestamp_ms_utc_ = boundary_ms_utc;
    return rows;
}

void WindowManager::Discard() {
    uint64_t count = 0;
    for (const auto& entry : series_) count += entry.second.Count();
    stats_.dropped_partial_window_observations.fetch_add(count);
    decltype(series_){}.swap(series_);
    stats_.active_series.store(0);
}

}  // namespace report_api::detail
