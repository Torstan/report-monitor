#pragma once

#include "accumulator.h"
#include "stats_counters.h"

#include <unordered_map>
#include <vector>

namespace report_api::detail {

// The collector owns the active window, its admission limit and every histogram.
class WindowManager {
public:
    WindowManager(int max_active_series, StatsCounters& stats)
        : max_active_series_(max_active_series), stats_(stats) {}

    // [first, last) is one nonempty run from a detached input buffer.
    void Record(const SeriesKey& key, const int64_t* first, const int64_t* last);
    std::vector<MetricRow> Rotate(int64_t boundary_ms_utc);
    void Discard();

private:
    const size_t max_active_series_;
    StatsCounters& stats_;
    int64_t timestamp_ms_utc_ = 0;
    std::unordered_map<SeriesKey, Accumulator, SeriesKeyHash> series_;
};

}  // namespace report_api::detail
