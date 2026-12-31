#pragma once

#include "accumulator.h"
#include "observation_ingress.h"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <vector>

namespace report_api::detail {

struct DeadlineResult {
    std::vector<MetricRow> rows;
    std::chrono::milliseconds next_wait{0};
};

// Single-consumer collector owning per-series mirror metadata, active UTC window
// accumulators, quota accounting, phase state machine, UTC minute boundary progression,
// and dynamic ID reclamation.
// Cold SeriesKey storage is kept in a separate SoA vector to preserve L1 density in Drain().
class Collector {
public:
    Collector(ObservationIngress& ingress, int64_t start_ms);
    Collector(const Collector&) = delete;
    Collector& operator=(const Collector&) = delete;

    std::chrono::milliseconds InitialWait() const noexcept { return initial_wait_; }

    // Drains all attached SPSC rings under the current phase and retires empty retired rings.
    void Drain();

    // Advances the nominal UTC minute boundary for the elapsed timer, drains pending rings,
    // and either discards a missed minute or snapshots and rotates the completed window.
    DeadlineResult OnDeadline(int64_t observed_ms);

    // Final shutdown path. When observed_ms is provided and has reached the pending boundary,
    // flushes or misses that completed boundary first; then drains remaining samples, transitions
    // to stopped, and discards any active partial window. Idempotent across repeated calls.
    std::vector<MetricRow> Finish(std::optional<int64_t> observed_ms = std::nullopt);

private:
    friend struct CollectorTestAccess;

    enum class Phase { warming, recording, recovering, stopped };

    struct WindowSlot {
        std::unique_ptr<Accumulator> acc;
        bool counted_dynamic = false;
    };

    void SyncMeta();
    bool MatchesSample(uint32_t series_id, uint32_t generation) const noexcept;
    void RecordSample(uint32_t series_id, uint32_t generation, int64_t value);
    void ReclaimInactiveDynamic();
    std::vector<MetricRow> StepBoundary(int64_t boundary_ms_utc, int64_t observed_ms);
    std::vector<MetricRow> RotateWindow(int64_t boundary_ms_utc);
    void MissWindow();
    void DiscardWindow();

    ObservationIngress& ingress_;
    const size_t max_active_series_;
    StatsCounters& stats_;
    Phase phase_ = Phase::warming;
    int64_t timestamp_ms_utc_ = 0;
    int64_t next_boundary_ms_ = 0;
    std::chrono::milliseconds initial_wait_{0};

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
