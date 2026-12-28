#pragma once

#include "accumulator.h"
#include "stats_counters.h"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

namespace report_api::detail {

// The collector owns the active window, its admission limit and every histogram.
class WindowManager {
public:
    WindowManager(int max_active_series, StatsCounters& stats)
        : max_active_series_(static_cast<size_t>(max_active_series)), stats_(stats) {}

    // Records one observation for a registered series ID (O(1) indexed access).
    void Record(uint32_t series_id, int64_t value);
    std::vector<MetricRow> Rotate(int64_t boundary_ms_utc, const std::vector<SeriesKey>& keys);
    void Discard();

private:
    const size_t max_active_series_;
    StatsCounters& stats_;
    int64_t timestamp_ms_utc_ = 0;
    std::vector<std::unique_ptr<Accumulator>> slots_;
    std::vector<uint32_t> active_ids_;
};

}  // namespace report_api::detail
