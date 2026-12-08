#include "sender.h"

#include <random>

namespace report_api::detail {
using namespace std::chrono_literals;

namespace {
std::chrono::milliseconds WithJitter(std::chrono::milliseconds base) {
    thread_local std::mt19937 rng{std::random_device{}()};
    std::uniform_int_distribution<int64_t> jitter(0, base.count() / 5);
    return base + std::chrono::milliseconds(jitter(rng));
}
Status Cancelled(Status last = {}) {
    Status result{StatusCode::kCancelled, "delivery cancelled"};
    result.Append(last);
    return result;
}
}  // namespace

SenderCore::SenderCore(int limit, StatsCounters& stats, std::unique_ptr<BatchWriter> writer, RetryDelay delay)
    : limit_(limit), stats_(stats), writer_(std::move(writer)),
      retry_delay_(delay ? std::move(delay) : WithJitter) {}

void SenderCore::Enqueue(PendingBatch batch) {
    {
        std::lock_guard lock(mu_);
        queue_.push_back(std::move(batch));
        ++stats_.pending_batches;
        stats_.pending_rows += queue_.back().rows.size();
        if (queue_.size() > limit_) {
            Finish(queue_.front(), true);
            queue_.pop_front();
        }
    }
    changed_.notify_one();
}

void SenderCore::CloseQueue() {
    {
        std::lock_guard lock(mu_);
        closed_ = true;
    }
    changed_.notify_one();
}

void SenderCore::Abort() {
    {
        std::lock_guard lock(mu_);
        aborted_.store(true);
    }
    changed_.notify_one();
    writer_->Abort();
}

void SenderCore::Finish(const PendingBatch& batch, bool dropped) {
    --stats_.pending_batches;
    stats_.pending_rows -= batch.rows.size();
    if (dropped) {
        ++stats_.dropped_batches;
        stats_.dropped_rows += batch.rows.size();
    }
}

Status SenderCore::WriteWithRetry(const PendingBatch& batch) {
    constexpr std::array<std::chrono::seconds, 6> backoff{1s, 2s, 4s, 8s, 16s, 30s};
    Status last;
    for (size_t attempt = 0; ; ++attempt) {
        if (aborted_.load()) return Cancelled(last);
        ++stats_.insert_attempts;
        auto result = writer_->Write(batch);
        if (result.status.ok()) {
            stats_.RecordInsertSuccess();
            Finish(batch, false);
            return {};
        }
        ++stats_.insert_failures;
        stats_.SetLastInsertError(result.status.message());
        if (aborted_.load()) {
            result.status.Append(last);
            return result.status;
        }
        last = std::move(result.status);
        if (!result.retryable || attempt == backoff.size()) {
            Finish(batch, true);
            return {};
        }
        const auto delay = retry_delay_(backoff[attempt]);
        std::unique_lock lock(mu_);
        if (changed_.wait_for(lock, delay, [&] { return aborted_.load(); })) return Cancelled(last);
    }
}

Status SenderCore::Run() {
    Status result;
    try {
        for (;;) {
            PendingBatch batch;
            {
                std::unique_lock lock(mu_);
                changed_.wait(lock, [&] { return aborted_.load() || !queue_.empty() || closed_; });
                if (aborted_.load()) {
                    result = Cancelled();
                    break;
                }
                if (queue_.empty()) break;
                batch = std::move(queue_.front());
                queue_.pop_front();
            }
            result = WriteWithRetry(batch);
            if (!result.ok()) break;
        }
    } catch (const std::exception& e) {
        result = {StatusCode::kInternal, e.what()};
    }
    result.Append(writer_->Close());
    return result;
}

}  // namespace report_api::detail
