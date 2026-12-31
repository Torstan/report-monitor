#include "collector.h"

#include <algorithm>
#include <chrono>
#include <new>
#include <utility>

namespace report_api::detail {

namespace {

constexpr uint8_t kFlagAllocated = 1;
constexpr uint8_t kFlagPinned = 2;
constexpr uint8_t kFlagInactiveOnce = 4;
constexpr uint8_t kFlagActive = 8;
constexpr uint8_t kFlagStateMask = kFlagAllocated | kFlagPinned;

constexpr int64_t kMinuteMs = 60'000;
constexpr int64_t kMaxEarlySlewMs = 1'000;

struct NextBoundary {
    int64_t boundary_ms;
    int64_t wait_ms;
};

int64_t NextMinuteMs(int64_t now_ms) noexcept {
    using namespace std::chrono;
    return (floor<minutes>(milliseconds(now_ms)) + minutes(1)) / milliseconds(1);
}

NextBoundary NextBoundaryAfter(int64_t boundary_ms, int64_t observed_ms) noexcept {
    // If the steady timer fired slightly before wall time crossed `boundary_ms`,
    // advance past `boundary_ms` to avoid scheduling an immediate micro-window.
    int64_t next = NextMinuteMs(observed_ms);
    if (next == boundary_ms) next = boundary_ms + kMinuteMs;
    return {next, std::min(next - observed_ms, kMinuteMs + kMaxEarlySlewMs)};
}

}  // namespace

Collector::Collector(ObservationIngress& ingress, int64_t start_ms)
    : ingress_(ingress),
      max_active_series_(ingress.max_active_series()),
      stats_(ingress.stats()),
      next_boundary_ms_(NextMinuteMs(start_ms)),
      initial_wait_(std::chrono::milliseconds(next_boundary_ms_ - start_ms)) {
    const size_t initial = std::min<size_t>(max_active_series_, 2048);
    generations_.reserve(initial);
    flags_.reserve(initial);
    slots_.reserve(initial);
    active_ids_.reserve(initial);
    keys_.reserve(initial);
}

void Collector::SyncMeta() {
    ingress_.SyncRegistryIfChanged(
        registry_version_,
        [&](const std::vector<ObservationIngress::RegistrySlot>& registry, size_t pinned_count) {
            const size_t n = registry.size();
            keys_.resize(n);
            generations_.resize(n);
            flags_.resize(n);
            for (size_t i = 0; i < n; ++i) {
                const auto& s = registry[i];
                const uint8_t state_flags = static_cast<uint8_t>(
                    (s.allocated ? kFlagAllocated : 0) | (s.pinned ? kFlagPinned : 0));
                const uint8_t old_state = flags_[i] & kFlagStateMask;
                if (generations_[i] != s.generation || old_state != state_flags) {
                    if (s.allocated) {
                        keys_[i] = s.key;
                    } else {
                        keys_[i] = {};
                    }
                    if (s.pinned && !(old_state & kFlagPinned)) {
                        if (i < slots_.size() && slots_[i].acc && slots_[i].counted_dynamic) {
                            slots_[i].counted_dynamic = false;
                            --dynamic_active_count_;
                        }
                    }
                    generations_[i] = s.generation;
                    flags_[i] = state_flags;
                }
            }
            pinned_count_ = pinned_count;
        });
}

bool Collector::MatchesSample(uint32_t series_id, uint32_t generation) const noexcept {
    if (series_id >= flags_.size()) return false;
    const uint8_t f = flags_[series_id];
    if (generation == kPinnedGeneration) return (f & kFlagPinned) != 0;
    return (f & kFlagAllocated) != 0 && generations_[series_id] == generation;
}

void Collector::RecordSample(uint32_t series_id, uint32_t generation, int64_t value) {
    if (!MatchesSample(series_id, generation)) {
        SyncMeta();
    }
    if (!MatchesSample(series_id, generation)) {
        if (generation != kPinnedGeneration) {
            stats_.dropped_observations.fetch_add(1, std::memory_order_relaxed);
        }
        return;
    }

    const bool is_pinned = (flags_[series_id] & kFlagPinned) != 0;
    if (series_id >= slots_.size()) {
        try {
            slots_.resize(static_cast<size_t>(series_id) + 1);
        } catch (const std::bad_alloc&) {
            stats_.dropped_observations.fetch_add(1, std::memory_order_relaxed);
            return;
        }
    }
    auto& slot = slots_[series_id];
    if (!slot.acc) {
        const bool quota_full =
            is_pinned ? (active_ids_.size() >= max_active_series_)
                      : (active_ids_.size() >= max_active_series_ ||
                         dynamic_active_count_ + pinned_count_ >= max_active_series_);
        if (quota_full) {
            stats_.dropped_new_series.fetch_add(1, std::memory_order_relaxed);
            return;
        }
        try {
            slot.acc = std::make_unique<Accumulator>();
            active_ids_.push_back(series_id);
        } catch (const std::bad_alloc&) {
            slot.acc.reset();
            stats_.dropped_observations.fetch_add(1, std::memory_order_relaxed);
            return;
        }
        slot.counted_dynamic = !is_pinned;
        if (!is_pinned) ++dynamic_active_count_;
        stats_.active_series.store(static_cast<int64_t>(active_ids_.size()),
                                   std::memory_order_relaxed);
    }
    const auto result = slot.acc->Observe(value);
    if (result.recorded) {
        stats_.accepted_observations.fetch_add(1, std::memory_order_relaxed);
        if (result.overflow) stats_.histogram_overflows.fetch_add(1, std::memory_order_relaxed);
        if (result.sum_overflow) stats_.sum_overflows.fetch_add(1, std::memory_order_relaxed);
    } else {
        stats_.dropped_observations.fetch_add(1, std::memory_order_relaxed);
    }
}

void Collector::ReclaimInactiveDynamic() {
    bool has_dynamic = false;
    for (uint8_t f : flags_) {
        if ((f & kFlagAllocated) && !(f & kFlagPinned)) {
            has_dynamic = true;
            break;
        }
    }
    if (!has_dynamic) return;

    for (uint32_t id : active_ids_) {
        if (id < flags_.size()) {
            flags_[id] = static_cast<uint8_t>((flags_[id] & ~kFlagInactiveOnce) | kFlagActive);
        }
    }

    // Two-rotation grace period: mark inactive dynamic slots once on their first
    // inactive recording rotation, and reclaim only after a second consecutive
    // inactive recording rotation. This prevents reclaiming warm-up keys or keys
    // registered concurrently between Drain() and RotateWindow().
    std::vector<uint32_t> to_reclaim;
    for (size_t i = 0; i < flags_.size(); ++i) {
        const bool was_active = (flags_[i] & kFlagActive) != 0;
        flags_[i] &= static_cast<uint8_t>(~kFlagActive);
        if ((flags_[i] & kFlagAllocated) && !(flags_[i] & kFlagPinned) && !was_active) {
            if (flags_[i] & kFlagInactiveOnce) {
                to_reclaim.push_back(static_cast<uint32_t>(i));
            } else {
                flags_[i] |= kFlagInactiveOnce;
            }
        }
    }
    if (to_reclaim.empty()) return;

    if (ingress_.ReclaimDynamicIds(to_reclaim)) {
        SyncMeta();
    }
}

void Collector::Drain() {
    ingress_.TakePendingRings(rings_);
    SyncMeta();

    uint64_t recovering_dropped = 0;
    for (size_t i = 0; i < rings_.size();) {
        auto& ring = rings_[i];
        switch (phase_) {
            case Phase::recording:
                ring->Drain([&](const Sample& s) { RecordSample(s.series_id, s.generation, s.value); });
                break;
            case Phase::recovering:
                recovering_dropped += ring->Drain([](const Sample&) {});
                break;
            case Phase::warming:
            case Phase::stopped:
                ring->Drain([](const Sample&) {});
                break;
        }

        if (ring->Retired() && ring->Empty()) {
            ingress_.RetireDrainedRing(ring);
            rings_[i] = std::move(rings_.back());
            rings_.pop_back();
        } else {
            ++i;
        }
    }

    if (recovering_dropped > 0) {
        stats_.dropped_partial_window_observations.fetch_add(recovering_dropped,
                                                             std::memory_order_relaxed);
    }
}

std::vector<MetricRow> Collector::StepBoundary(int64_t boundary_ms_utc, int64_t observed_ms) {
    Drain();
    if (observed_ms - boundary_ms_utc >= kMinuteMs) {
        MissWindow();
        return {};
    }
    return RotateWindow(boundary_ms_utc);
}

DeadlineResult Collector::OnDeadline(int64_t observed_ms) {
    const int64_t boundary = next_boundary_ms_;
    const auto next = NextBoundaryAfter(boundary, observed_ms);
    next_boundary_ms_ = next.boundary_ms;
    return {StepBoundary(boundary, observed_ms), std::chrono::milliseconds(next.wait_ms)};
}

std::vector<MetricRow> Collector::Finish(std::optional<int64_t> observed_ms) {
    std::vector<MetricRow> rows;
    if (phase_ != Phase::stopped && observed_ms && *observed_ms >= next_boundary_ms_) {
        rows = StepBoundary(next_boundary_ms_, *observed_ms);
    }
    Drain();
    phase_ = Phase::stopped;
    DiscardWindow();
    return rows;
}

std::vector<MetricRow> Collector::RotateWindow(int64_t boundary_ms_utc) {
    const bool was_recording = (phase_ == Phase::recording);
    phase_ = Phase::recording;
    SyncMeta();

    std::vector<MetricRow> rows;
    rows.reserve(active_ids_.size());
    for (uint32_t id : active_ids_) {
        if (id < keys_.size() && slots_[id].acc) {
            rows.push_back(slots_[id].acc->Snapshot(keys_[id], timestamp_ms_utc_));
        }
        slots_[id].acc.reset();
        slots_[id].counted_dynamic = false;
    }
    dynamic_active_count_ = 0;
    stats_.active_series.store(0, std::memory_order_relaxed);
    timestamp_ms_utc_ = boundary_ms_utc;

    if (was_recording) {
        ReclaimInactiveDynamic();
    }
    active_ids_.clear();
    std::sort(rows.begin(), rows.end(), [](const auto& a, const auto& b) { return a.key < b.key; });
    return rows;
}

void Collector::MissWindow() {
    DiscardWindow();
    // Missed/recovering windows drop samples without per-series activity tracking,
    // breaking any consecutive-inactive-recording streak.
    for (uint8_t& f : flags_) {
        f &= static_cast<uint8_t>(~kFlagInactiveOnce);
    }
    if (phase_ != Phase::warming) {
        phase_ = Phase::recovering;
    }
}

void Collector::DiscardWindow() {
    uint64_t count = 0;
    for (uint32_t id : active_ids_) {
        if (slots_[id].acc) {
            count += static_cast<uint64_t>(slots_[id].acc->Count());
            slots_[id].acc.reset();
            slots_[id].counted_dynamic = false;
        }
    }
    active_ids_.clear();
    dynamic_active_count_ = 0;
    stats_.dropped_partial_window_observations.fetch_add(count, std::memory_order_relaxed);
    stats_.active_series.store(0, std::memory_order_relaxed);
}

}  // namespace report_api::detail
