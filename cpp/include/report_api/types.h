#pragma once

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <string>

namespace report_api {

inline constexpr int kDefaultMaxActiveSeries = 2000;
inline constexpr int kDefaultMaxPendingBatches = 10;
inline constexpr std::chrono::milliseconds kDefaultTimeout{5000};
inline constexpr size_t kDefaultSpscRingCapacity = 16384;
inline constexpr std::chrono::microseconds kDefaultCollectorPollInterval{500};
inline constexpr int64_t kMinTrackableUs = 1;
inline constexpr int64_t kMaxTrackableUs = 100'000'000;
inline constexpr int kHdrSignificantDigits = 2;

using Tags = std::array<std::string, 5>;

enum class WorkerRole { kCollector, kSender };

// Opaque handle returned by Reporter::RegisterSeries for zero-allocation hot-path recording.
struct SeriesHandle {
    static constexpr uint32_t kInvalidId = UINT32_MAX;
    uint32_t id = kInvalidId;

    constexpr bool valid() const noexcept { return id != kInvalidId; }
    constexpr bool operator==(SeriesHandle other) const noexcept { return id == other.id; }
    constexpr bool operator!=(SeriesHandle other) const noexcept { return id != other.id; }
};

struct HttpConfig {
    std::string endpoint;
    std::string bearer_token;
    std::chrono::milliseconds dial_timeout{0}, request_timeout{0};
};

struct Config {
    std::string namespace_name;
    std::string service_name;
    HttpConfig http;
    int max_active_series = 0;
    int max_pending_batches = 0;
    size_t spsc_ring_capacity = 0;
    std::chrono::microseconds collector_poll_interval{0};
    bool lock_ring_memory = false;
    std::function<void(WorkerRole)> worker_thread_init;
};

struct ReporterStats {
    uint64_t accepted_observations = 0, dropped_partial_window_observations = 0;
    uint64_t invalid_intervals = 0, dropped_new_series = 0, dropped_observations = 0;
    uint64_t histogram_overflows = 0, sum_overflows = 0;
    int64_t active_series = 0, pending_batches = 0, pending_rows = 0;
    uint64_t dropped_batches = 0, dropped_rows = 0;
    uint64_t insert_attempts = 0, insert_failures = 0, insert_successes = 0;
    std::optional<std::chrono::system_clock::time_point> last_insert_success_at;
    std::string last_insert_error;
    uint64_t dropped_queue_full_observations = 0;
};

}  // namespace report_api
