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
    // Pinned (RegisterSeries) handles always have priority over dynamic Report() series
    // within max_active_series_.
    void Record(uint32_t series_id, int64_t value, bool is_pinned, size_t pinned_reserved);

    // Snapshots active series, clears the window, and populates active_out with the IDs
    // that were active in the closed window (for dynamic ID reclamation).
    std::vector<MetricRow> Rotate(int64_t boundary_ms_utc, const std::vector<SeriesKey>& keys,
                                  std::vector<uint32_t>* active_out = nullptr);
    void Discard();

private:
    const size_t max_active_series_;
    StatsCounters& stats_;
    int64_t timestamp_ms_utc_ = 0;
    std::vector<std::unique_ptr<Accumulator>> slots_;
    std::vector<uint32_t> active_ids_;
    size_t dynamic_active_count_ = 0;
};

}  // namespace report_api::detail
