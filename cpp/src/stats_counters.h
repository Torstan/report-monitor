#pragma once

#include "report_api/types.h"

#include <atomic>
#include <mutex>
#include <utility>

namespace report_api::detail {

// Shared collector and delivery counters. Call ObservationIngress::SnapshotStats()
// for a complete ReporterStats snapshot including ring-local drops and invalid intervals.
class StatsCounters {
public:
    std::atomic<uint64_t> accepted_observations{0}, dropped_partial_window_observations{0};
    std::atomic<uint64_t> invalid_intervals{0}, dropped_new_series{0}, dropped_observations{0};
    std::atomic<uint64_t> histogram_overflows{0}, sum_overflows{0};
    std::atomic<int64_t> active_series{0}, pending_batches{0}, pending_rows{0};
    std::atomic<uint64_t> dropped_batches{0}, dropped_rows{0};
    std::atomic<uint64_t> insert_attempts{0}, insert_failures{0};

    void SetLastInsertError(std::string error) {
        std::lock_guard lock(delivery_mu_);
        last_insert_error_ = std::move(error);
    }

    void RecordInsertSuccess() {
        std::lock_guard lock(delivery_mu_);
        ++insert_successes_;
        last_insert_success_at_ = std::chrono::system_clock::now();
        last_insert_error_.clear();
    }

    // Returns shared collector/delivery counters only (omits per-ring local counters).
    ReporterStats SnapshotShared() const {
        ReporterStats stats;
        stats.accepted_observations = accepted_observations.load();
        stats.dropped_partial_window_observations = dropped_partial_window_observations.load();
        stats.invalid_intervals = invalid_intervals.load();
        stats.dropped_new_series = dropped_new_series.load();
        stats.dropped_observations = dropped_observations.load();
        stats.histogram_overflows = histogram_overflows.load();
        stats.sum_overflows = sum_overflows.load();
        stats.active_series = active_series.load();
        stats.pending_batches = pending_batches.load();
        stats.pending_rows = pending_rows.load();
        stats.dropped_batches = dropped_batches.load();
        stats.dropped_rows = dropped_rows.load();
        stats.insert_attempts = insert_attempts.load();
        stats.insert_failures = insert_failures.load();
        std::lock_guard lock(delivery_mu_);
        stats.insert_successes = insert_successes_;
        stats.last_insert_success_at = last_insert_success_at_;
        stats.last_insert_error = last_insert_error_;
        return stats;
    }

private:
    mutable std::mutex delivery_mu_;
    uint64_t insert_successes_ = 0;
    std::optional<std::chrono::system_clock::time_point> last_insert_success_at_;
    std::string last_insert_error_;
};

}  // namespace report_api::detail
