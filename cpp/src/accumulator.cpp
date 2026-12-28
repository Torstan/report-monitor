#include "accumulator.h"

#include <hdr/hdr_histogram.h>

#include <algorithm>
#include <limits>
#include <new>
#include <tuple>

namespace report_api::detail {

bool SeriesKey::Matches(std::string_view name, const Tags& other_tags) const {
    if (metric_name != name) return false;
    for (size_t i = 0; i < tags.size(); ++i) {
        if (tags[i].empty() && other_tags[i].empty()) continue;
        if (tags[i] != other_tags[i]) return false;
    }
    return true;
}

bool SeriesKey::operator==(const SeriesKey& other) const {
    return Matches(other.metric_name, other.tags);
}

bool SeriesKey::operator<(const SeriesKey& other) const {
    return std::tie(metric_name, tags) < std::tie(other.metric_name, other.tags);
}

std::size_t HashSeriesParts(std::string_view metric_name, const Tags& tags) noexcept {
    uint64_t hash = 14695981039346656037ULL;
    const auto append = [&](std::string_view part) {
        for (unsigned char byte : part) {
            hash = (hash ^ byte) * 1099511628211ULL;
        }
        hash = (hash ^ 0xff) * 1099511628211ULL;
    };
    append(metric_name);
    for (const auto& tag : tags) append(tag);
    return static_cast<std::size_t>(hash);
}

std::size_t SeriesKeyHash::operator()(const SeriesKey& key) const noexcept {
    return HashSeriesParts(key.metric_name, key.tags);
}

Accumulator::Accumulator() {
    if (hdr_init(kMinTrackableUs, kMaxTrackableUs, kHdrSignificantDigits, &histogram_) != 0) {
        throw std::bad_alloc();
    }
}

Accumulator::~Accumulator() {
    hdr_close(histogram_);
}

ObserveResult Accumulator::Observe(int64_t value) {
    if (!hdr_record_value(histogram_, std::clamp(value, kMinTrackableUs, kMaxTrackableUs))) {
        return {};
    }
    min_ = histogram_->total_count == 1 ? value : std::min(min_, value);
    max_ = std::max(max_, value);
    const bool overflow = value > kMaxTrackableUs;
    if (overflow) ++overflow_count_;
    constexpr int64_t max_sum = std::numeric_limits<int64_t>::max();
    const bool sum_overflow = value > max_sum - sum_;
    sum_ = sum_overflow ? max_sum : sum_ + value;
    return {true, overflow, sum_overflow};
}

MetricRow Accumulator::Snapshot(const SeriesKey& key, int64_t timestamp_ms_utc) const {
    return {key, sum_, Count(), min_, hdr_value_at_percentile(histogram_, 50.0),
            hdr_value_at_percentile(histogram_, 99.0), hdr_value_at_percentile(histogram_, 99.5),
            max_, overflow_count_, timestamp_ms_utc};
}

int64_t Accumulator::Count() const {
    return histogram_->total_count;
}

}  // namespace report_api::detail
