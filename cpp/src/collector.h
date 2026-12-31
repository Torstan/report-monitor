#pragma once

#include "accumulator.h"
#include "observation_ingress.h"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

namespace report_api::detail {

inline constexpr int64_t kMinuteMs = 60'000;
inline constexpr int64_t kMaxEarlySlewMs = 1'000;

struct NextBoundary {
    int64_t boundary_ms;
    int64_t wait_ms;
};

int64_t NextMinuteMs(int64_t now_ms) noexcept;
NextBoundary NextBoundaryAfter(int64_t boundary_ms, int64_t observed_ms) noexcept;

// Single-consumer collector owning per-series mirror metadata, active UTC window
// accumulators, quota accounting, phase state machine, and dynamic ID reclamation.
// Cold SeriesKey storage is kept in a separate SoA vector to preserve L1 density in Drain().
class Collector {
public:
    explicit Collector(ObservationIngress& ingress);
    Collector(const Collector&) = delete;
    Collector& operator=(const Collector&) = delete;

    // Drains all attached SPSC rings under the current phase and retires empty retired rings.
    void Drain();

    // Transitions into recording, snapshots and sorts active rows, resets the window,
    // and reclaims dynamic IDs that have remained inactive for two consecutive recording windows.
    std::vector<MetricRow> RotateWindow(int64_t boundary_ms_utc);

    // Discards the active window after a missed minute and enters recovering if already recording.
    void MissWindow();

    // Discards active window observations into dropped_partial_window_observations.
    void DiscardWindow();

    // Final shutdown drain: drains remaining samples under the current phase, transitions to
    // stopped, and discards the final partial window.
    void DiscardAndStop();

private:
    enum class Phase { warming, recording, recovering, stopped };

    struct WindowSlot {
        std::unique_ptr<Accumulator> acc;
        bool counted_dynamic = false;
    };

    void SyncMeta();
    bool MatchesSample(uint32_t series_id, uint32_t generation) const noexcept;
    void RecordSample(uint32_t series_id, uint32_t generation, int64_t value);
    void ReclaimInactiveDynamic();

    ObservationIngress& ingress_;
    const size_t max_active_series_;
    StatsCounters& stats_;
    Phase phase_ = Phase::warming;
    int64_t timestamp_ms_utc_ = 0;

    uint64_t registry_version_ = 0;
    size_t pinned_count_ = 0;
    std::vector<std::shared_ptr<SpscRing>> rings_;

    // Hot SoA arrays touched on Drain() samples.
    std::vector<uint32_t> generations_;
    std::vector<uint8_t> flags_;  // bit 0 = allocated, bit 1 = pinned, bit 2 = inactive_once, bit 3 = active
    std::vector<WindowSlot> slots_;
    std::vector<uint32_t> active_ids_;
    size_t dynamic_active_count_ = 0;

    // Cold array touched only in SyncMeta() and RotateWindow().
    std::vector<SeriesKey> keys_;
};

}  // namespace report_api::detail
