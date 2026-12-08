#pragma once

#include "window_manager.h"

#include <array>
#include <mutex>
#include <string_view>

namespace report_api::detail {

class ObservationIngress {
public:
    enum class Phase { warming, recording, recovering, stopped };

    explicit ObservationIngress(StatsCounters& stats);
    // Returns true when this shard receives its first pending observation.
    bool Push(int64_t value, std::string_view metric_name, const Tags& tags);
    void Drain(WindowManager& windows);
    void Cut(Phase phase, WindowManager& windows);

private:
    struct Run {
        SeriesKey key;
        size_t end;  // Exclusive offset in the buffer's values.
        Run(std::string_view name, const Tags& tags, size_t end)
            : key{std::string(name), tags}, end(end) {}
    };
    struct Buffer {
        std::vector<int64_t> values;
        std::vector<Run> runs;
        void Reserve(size_t capacity);
        void Consume(WindowManager& windows);
    };
    struct Shard {
        std::mutex mu;
        Buffer pending, batch;
    };
    static constexpr size_t kShards = 32, kCapacity = 1024;
    std::array<Shard, kShards> shards_;
    std::atomic<unsigned> next_{0};
    Phase phase_ = Phase::warming;  // Readers hold a shard; the writer holds all shards.
    StatsCounters& stats_;
};

}  // namespace report_api::detail
