#pragma once

#include "http_writer.h"
#include "stats_counters.h"

#include <condition_variable>
#include <deque>
#include <functional>
#include <memory>

namespace report_api::detail {

using RetryDelay = std::function<std::chrono::milliseconds(std::chrono::milliseconds)>;

class SenderCore {
public:
    SenderCore(int limit, StatsCounters& stats, std::unique_ptr<BatchWriter> writer, RetryDelay delay);
    void Enqueue(PendingBatch batch);
    void CloseQueue();
    void Abort();
    Status Run();

private:
    void Finish(const PendingBatch& batch, bool dropped);
    Status WriteWithRetry(const PendingBatch& batch);

    size_t limit_;
    StatsCounters& stats_;
    std::unique_ptr<BatchWriter> writer_;
    RetryDelay retry_delay_;
    std::mutex mu_;
    std::condition_variable changed_;
    std::deque<PendingBatch> queue_;
    bool closed_ = false;
    std::atomic<bool> aborted_{false};
};

}  // namespace report_api::detail
