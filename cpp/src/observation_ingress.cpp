#include "observation_ingress.h"

namespace report_api::detail {

void ObservationIngress::Buffer::Reserve(size_t capacity) {
    values.reserve(capacity);
    runs.reserve(capacity);
}

ObservationIngress::ObservationIngress(StatsCounters& stats) : stats_(stats) {
    for (auto& shard : shards_) {
        shard.pending.Reserve(kCapacity);
        shard.batch.Reserve(kCapacity);
    }
}

bool ObservationIngress::Push(int64_t value, std::string_view name, const Tags& tags) {
    // An index stays valid across reporter lifetimes. Spread a single busy
    // producer's bursts across shards without updating a shared cursor per call.
    struct Cursor { unsigned index, remaining; };
    thread_local Cursor cursor{};
    if (!cursor.remaining) {
        cursor.index = next_.fetch_add(1, std::memory_order_relaxed) % shards_.size();
        cursor.remaining = 64;
    }
    --cursor.remaining;
    auto& shard = shards_[cursor.index];
    std::lock_guard lock(shard.mu);
    if (phase_ != Phase::recording) {
        if (phase_ == Phase::recovering) ++stats_.dropped_partial_window_observations;
        return false;
    }
    auto& buffer = shard.pending;
    if (buffer.values.size() == kCapacity) {
        ++stats_.dropped_queue_full_observations;
        return false;
    }
    const auto end = buffer.values.size() + 1;
    if (buffer.runs.empty() || !buffer.runs.back().key.Matches(name, tags)) {
        // Copy caller-owned strings before committing the value. Both vectors are reserved.
        buffer.runs.emplace_back(name, tags, end);
    } else {
        buffer.runs.back().end = end;
    }
    buffer.values.push_back(value);
    return end == 1;
}

void ObservationIngress::Buffer::Consume(WindowManager& windows) {
    size_t begin = 0;
    for (const auto& run : runs) {
        windows.Record(run.key, values.data() + begin, values.data() + run.end);
        begin = run.end;
    }
    runs.clear();
    values.clear();
}

void ObservationIngress::Drain(WindowManager& windows) {
    for (auto& shard : shards_) {
        {
            std::lock_guard lock(shard.mu);
            std::swap(shard.pending, shard.batch);
        }
        shard.batch.Consume(windows);
    }
}

void ObservationIngress::Cut(Phase phase, WindowManager& windows) {
    // Linearize every producer at the same cut before processing the old buffers.
    {
        std::array<std::unique_lock<std::mutex>, kShards> locks;
        for (size_t i = 0; i < shards_.size(); ++i) locks[i] = std::unique_lock(shards_[i].mu);
        if (phase != Phase::recovering || phase_ != Phase::warming) phase_ = phase;
        for (auto& shard : shards_) {
            std::swap(shard.pending, shard.batch);
            if (phase == Phase::stopped) shard.pending = {};
        }
    }
    for (auto& shard : shards_) {
        shard.batch.Consume(windows);
        if (phase == Phase::stopped) shard.batch = {};
    }
}

}  // namespace report_api::detail
