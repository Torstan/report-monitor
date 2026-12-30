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

    // Reconciles dynamic_active_count_ when an active dynamic series is promoted to pinned mid-window.
    void MarkPinned(uint32_t series_id) noexcept;

    // Snapshots active series, clears the window, and swaps the closed window's active IDs into
    // active_out (for dynamic ID reclamation).
    std::vector<MetricRow> Rotate(int64_t boundary_ms_utc, const std::vector<SeriesKey>& keys,
                                  std::vector<uint32_t>& active_out);
    void Discard();

private:
    struct Slot {
        std::unique_ptr<Accumulator> acc;
        bool counted_dynamic = false;
    };

    const size_t max_active_series_;
    StatsCounters& stats_;
    int64_t timestamp_ms_utc_ = 0;
    std::vector<Slot> slots_;
    std::vector<uint32_t> active_ids_;
    size_t dynamic_active_count_ = 0;
};

}  // namespace report_api::detail
