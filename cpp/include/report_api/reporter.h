#pragma once

#include "report_api/status.h"
#include "report_api/types.h"

#include <memory>
#include <string_view>

namespace report_api {
namespace detail {
struct ReporterFactory;
class SpscRing;
}  // namespace detail

// Single-thread owned lock-free recorder backed by a dedicated SPSC ring buffer.
// Do not call Record concurrently on the same ThreadRecorder instance.
class ThreadRecorder {
public:
    ~ThreadRecorder();
    ThreadRecorder(ThreadRecorder&&) noexcept;
    ThreadRecorder& operator=(ThreadRecorder&&) noexcept;
    ThreadRecorder(const ThreadRecorder&) = delete;
    ThreadRecorder& operator=(const ThreadRecorder&) = delete;

    // Wait-free hot path: zero locks, zero heap allocations, zero syscalls.
    // Accepts any nonnegative integer observation value (unit-agnostic).
    bool Record(SeriesHandle handle, int64_t value) noexcept;

private:
    friend class Reporter;
    explicit ThreadRecorder(std::shared_ptr<detail::SpscRing> ring) noexcept;
    std::shared_ptr<detail::SpscRing> ring_;
};

class Reporter {
public:
    static Status Create(const Config& config, std::unique_ptr<Reporter>* out);
    ~Reporter();
    Reporter(const Reporter&) = delete;
    Reporter& operator=(const Reporter&) = delete;
    Reporter(Reporter&&) = delete;
    Reporter& operator=(Reporter&&) = delete;

    // Cold-path registration for ultra-low-latency hot-path recording.
    // Idempotent for identical (metric_name, tags). Returned handle is safe to share across threads.
    Status RegisterSeries(std::string_view metric_name, const Tags& tags, SeriesHandle* out);

    // Allocates and pre-faults a dedicated SPSC ring on the calling thread.
    Status CreateThreadRecorder(std::unique_ptr<ThreadRecorder>* out);

    void Report(int64_t interval_us, std::string_view metric_name, const Tags& tags = {});
    ReporterStats Stats() const;
    // The first close sets the drain budget. A negative timeout waits indefinitely.
    Status Close(std::chrono::milliseconds timeout = kDefaultTimeout);

private:
    friend struct detail::ReporterFactory;
    struct Impl;
    explicit Reporter(std::unique_ptr<Impl> impl);
    std::unique_ptr<Impl> impl_;
};

}  // namespace report_api
