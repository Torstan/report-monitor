#pragma once

#include "report_api/types.h"

#include <cstddef>
#include <string_view>

struct hdr_histogram;

namespace report_api::detail {

struct SeriesKey {
    std::string metric_name;
    Tags tags{};
    bool Matches(std::string_view name, const Tags& other_tags) const;
    bool operator==(const SeriesKey& other) const;
    bool operator<(const SeriesKey& other) const;
};

std::size_t HashSeriesParts(std::string_view metric_name, const Tags& tags) noexcept;

struct SeriesKeyHash {
    std::size_t operator()(const SeriesKey& key) const noexcept;
};

struct MetricRow {
    SeriesKey key;
    int64_t sum = 0, count = 0, min = 0;
    int64_t p50 = 0, p99 = 0, p995 = 0, max = 0;
    int64_t histogram_overflow_count = 0, timestamp_ms_utc = 0;
};

struct ObserveResult {
    bool recorded = false, overflow = false, sum_overflow = false;
};

class Accumulator {
public:
    Accumulator();
    ~Accumulator();
    Accumulator(const Accumulator&) = delete;
    Accumulator& operator=(const Accumulator&) = delete;
    ObserveResult Observe(int64_t value);

    MetricRow Snapshot(const SeriesKey& key, int64_t timestamp_ms_utc) const;
    int64_t Count() const;

private:
    hdr_histogram* histogram_;
    int64_t sum_ = 0, min_ = 0, max_ = 0, overflow_count_ = 0;
};

}  // namespace report_api::detail
