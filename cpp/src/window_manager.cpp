#include "window_manager.h"

#include <algorithm>
#include <new>

namespace report_api::detail {

void WindowManager::MarkPinned(uint32_t series_id) noexcept {
    if (series_id < slots_.size() && slots_[series_id].acc && slots_[series_id].counted_dynamic) {
        slots_[series_id].counted_dynamic = false;
        --dynamic_active_count_;
    }
}

void WindowManager::Record(uint32_t series_id, int64_t value, bool is_pinned,
                           size_t pinned_reserved) {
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
                         dynamic_active_count_ + pinned_reserved >= max_active_series_);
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

std::vector<MetricRow> WindowManager::Rotate(int64_t boundary_ms_utc,
                                             const std::vector<SeriesKey>& keys,
                                             std::vector<uint32_t>& active_out) {
    std::vector<MetricRow> rows;
    rows.reserve(active_ids_.size());
    for (uint32_t id : active_ids_) {
        if (id < keys.size() && slots_[id].acc) {
            rows.push_back(slots_[id].acc->Snapshot(keys[id], timestamp_ms_utc_));
        }
        slots_[id].acc.reset();
        slots_[id].counted_dynamic = false;
    }
    active_out.clear();
    active_out.swap(active_ids_);
    dynamic_active_count_ = 0;
    std::sort(rows.begin(), rows.end(), [](const auto& a, const auto& b) { return a.key < b.key; });
    stats_.active_series.store(0, std::memory_order_relaxed);
    timestamp_ms_utc_ = boundary_ms_utc;
    return rows;
}

void WindowManager::Discard() {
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
