#include "report_api/reporter.h"
#include "test_support.h"

#include <algorithm>
#include <atomic>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

using namespace std::chrono_literals;
using namespace report_api;

namespace {

using SteadyClock = std::chrono::steady_clock;
using SystemClock = std::chrono::system_clock;

constexpr uint64_t kDefaultQps = 10'000;
constexpr int kBoundaryKeys = 200;

inline uint64_t SplitMix64(uint64_t& state) noexcept {
    uint64_t z = (state += 0x9e3779b97f4a7c15ULL);
    z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ULL;
    z = (z ^ (z >> 27)) * 0x94d049bb133111ebULL;
    return z ^ (z >> 31);
}

// Monotonic steady-clock token bucket with bounded burst capacity to absorb OS sleep jitter
// while preserving exact long-run average emission rate.
class TokenBucket {
public:
    TokenBucket(double rate_per_sec, double capacity)
        : rate_(rate_per_sec),
          capacity_(std::max(1.0, capacity)),
          tokens_(0.0),
          last_refill_(SteadyClock::now()) {}

    bool Acquire(const std::atomic<bool>& stop) {
        for (;;) {
            const auto now = SteadyClock::now();
            const double elapsed = std::chrono::duration<double>(now - last_refill_).count();
            if (elapsed > 0.0) {
                tokens_ = std::min(capacity_, tokens_ + elapsed * rate_);
                last_refill_ = now;
            }
            if (tokens_ >= 1.0) {
                tokens_ -= 1.0;
                return true;
            }
            if (stop.load(std::memory_order_relaxed)) return false;
            const double deficit_sec = (1.0 - tokens_) / rate_;
            const auto deficit_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::duration<double>(deficit_sec));
            const auto step = std::min(
                deficit_ns, std::chrono::duration_cast<std::chrono::nanoseconds>(5ms));
            if (step > 0ns) {
                std::this_thread::sleep_for(step);
            } else {
                std::this_thread::yield();
            }
        }
    }

private:
    double rate_;
    double capacity_;
    double tokens_;
    SteadyClock::time_point last_refill_;
};

bool ParsePositiveU64(std::string_view text, uint64_t& out) {
    if (text.empty()) return false;
    const char* end = text.data() + text.size();
    const auto res = std::from_chars(text.data(), end, out);
    return res.ec == std::errc{} && res.ptr == end && out >= 2;
}

uint64_t ResolveQps(int argc, char** argv) {
    uint64_t qps = kDefaultQps;
    if (const char* env_qps = std::getenv("REPORT_API_E2E_QPS"); env_qps && *env_qps) {
        CHECK(ParsePositiveU64(env_qps, qps));
    }
    for (int i = 2; i < argc; ++i) {
        const std::string_view arg = argv[i];
        if (arg == "--qps") {
            CHECK(i + 1 < argc && ParsePositiveU64(argv[++i], qps));
        } else if (arg.substr(0, 6) == "--qps=") {
            CHECK(ParsePositiveU64(arg.substr(6), qps));
        } else {
            std::cerr << "unexpected argument: " << arg << '\n';
            std::exit(2);
        }
    }
    return qps;
}

uint64_t SumCounts(const std::vector<std::atomic<uint64_t>>& counters) {
    uint64_t total = 0;
    for (const auto& c : counters) {
        total += c.load(std::memory_order_relaxed);
    }
    return total;
}

int64_t NearestMinuteMs(SystemClock::time_point tp) {
    const auto rounded = std::chrono::floor<std::chrono::minutes>(tp + 30s);
    return std::chrono::duration_cast<std::chrono::milliseconds>(rounded.time_since_epoch())
        .count();
}

}  // namespace

int main(int argc, char** argv) {
    const char* endpoint = std::getenv("REPORT_API_TEST_INGEST_URL");
    if (!endpoint || !*endpoint) return 77;
    CHECK(argc >= 2 && argv[1][0] != '\0');

    const std::string namespace_name = argv[1];
    const uint64_t target_qps = ResolveQps(argc, argv);

    Config config;
    config.namespace_name = namespace_name;
    config.service_name = "cpp-token-bucket-e2e";
    config.http.endpoint = endpoint;
    if (const char* token = std::getenv("REPORT_API_TEST_BEARER_TOKEN")) {
        config.http.bearer_token = token;
    }

    std::unique_ptr<Reporter> reporter;
    CHECK_OK(Reporter::Create(config, &reporter));

    SeriesHandle h_pinned_succ{};
    SeriesHandle h_pinned_fail{};
    CHECK_OK(reporter->RegisterSeries("tb_pinned", {"succ"}, &h_pinned_succ));
    CHECK_OK(reporter->RegisterSeries("tb_pinned", {"fail", "timeout"}, &h_pinned_fail));

    // Use an even number of workers so pinned ThreadRecorder and legacy Report each own half.
    const size_t worker_count = target_qps >= 2'000 ? 4 : 2;
    const size_t half = worker_count / 2;
    const uint64_t pinned_qps = target_qps / 2;
    const uint64_t legacy_qps = target_qps - pinned_qps;

    std::vector<std::atomic<uint64_t>> worker_emitted(worker_count);
    for (auto& c : worker_emitted) c.store(0, std::memory_order_relaxed);
    std::atomic<bool> stop_workers{false};
    std::atomic<int64_t> minute1_ms{0};

    std::vector<std::thread> workers;
    workers.reserve(worker_count + 1);

    for (size_t i = 0; i < half; ++i) {
        const uint64_t rate = pinned_qps / half + (i < pinned_qps % half ? 1 : 0);
        workers.emplace_back([&, i, rate] {
            std::unique_ptr<ThreadRecorder> recorder;
            CHECK_OK(reporter->CreateThreadRecorder(&recorder));
            TokenBucket bucket(static_cast<double>(rate),
                               std::max(1.0, static_cast<double>(rate) * 0.05));
            uint64_t rng = 0x1000ULL + i;
            uint64_t seq = 0;
            while (bucket.Acquire(stop_workers)) {
                if (seq % 10 != 0) {
                    const int64_t val = static_cast<int64_t>(100 + (SplitMix64(rng) % 9'901));
                    CHECK(recorder->Record(h_pinned_succ, val));
                } else {
                    const int64_t val = static_cast<int64_t>(10'000 + (SplitMix64(rng) % 40'001));
                    CHECK(recorder->Record(h_pinned_fail, val));
                }
                ++seq;
                worker_emitted[i].store(seq, std::memory_order_relaxed);
            }
        });
    }

    for (size_t i = 0; i < half; ++i) {
        const size_t idx = half + i;
        const uint64_t rate = legacy_qps / half + (i < legacy_qps % half ? 1 : 0);
        workers.emplace_back([&, idx, rate] {
            const Tags succ{"succ"};
            const Tags fail{"fail", "upstream"};
            TokenBucket bucket(static_cast<double>(rate),
                               std::max(1.0, static_cast<double>(rate) * 0.05));
            uint64_t rng = 0x2000ULL + idx;
            uint64_t seq = 0;
            while (bucket.Acquire(stop_workers)) {
                if (seq % 10 != 0) {
                    const int64_t val = static_cast<int64_t>(200 + (SplitMix64(rng) % 19'801));
                    reporter->Report(val, "tb_legacy", succ);
                } else {
                    const int64_t val = static_cast<int64_t>(20'000 + (SplitMix64(rng) % 60'001));
                    reporter->Report(val, "tb_legacy", fail);
                }
                ++seq;
                worker_emitted[idx].store(seq, std::memory_order_relaxed);
            }
        });
    }

    // Dedicated cross-boundary probe for dynamic keys:
    // 1. Emits warmup_dyn across warming -> M1 so M1 exercises warm-up key survival.
    // 2. Emits kBoundaryKeys unique dynamic keys across [M2 - 150ms, M2 + 150ms] (strictly
    //    between M1 and M3) so every key must persist in ClickHouse across M1 + M2 with zero loss.
    std::atomic<int> boundary_sent{0};
    std::atomic<int64_t> boundary_sum{0};
    workers.emplace_back([&] {
        const Tags warm_tag{"warm"};
        const Tags boundary_tag{"boundary"};
        while (!stop_workers.load(std::memory_order_relaxed)) {
            reporter->Report(500, "warmup_dyn", warm_tag);
            const int64_t m1 = minute1_ms.load(std::memory_order_acquire);
            if (m1 > 0) {
                const auto now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                        SystemClock::now().time_since_epoch())
                                        .count();
                if (now_ms >= m1 + 2'000) break;
            }
            std::this_thread::sleep_for(1ms);
        }

        const int64_t m1 = minute1_ms.load(std::memory_order_acquire);
        if (m1 == 0 || stop_workers.load(std::memory_order_relaxed)) return;
        const auto m2 = SystemClock::time_point{std::chrono::milliseconds(m1 + 60'000)};
        const auto burst_start = m2 - 150ms;
        while (!stop_workers.load(std::memory_order_relaxed) && SystemClock::now() < burst_start) {
            std::this_thread::sleep_for(10ms);
        }
        int64_t sum = 0;
        for (int i = 0; i < kBoundaryKeys && !stop_workers.load(std::memory_order_relaxed); ++i) {
            const int64_t value = 1'000 + i;
            reporter->Report(value, "boundary_dyn_" + std::to_string(i), boundary_tag);
            sum += value;
            boundary_sent.fetch_add(1, std::memory_order_relaxed);
            std::this_thread::sleep_until(burst_start + std::chrono::microseconds(1'500 * (i + 1)));
        }
        boundary_sum.store(sum, std::memory_order_release);
    });

    // Wait for warm-up to finish and the first UTC minute (M1) to open.
    const auto open_deadline = SteadyClock::now() + 75s;
    while (reporter->Stats().accepted_observations == 0) {
        CHECK(SteadyClock::now() < open_deadline);
        std::this_thread::sleep_for(5ms);
    }
    const auto m1_steady = SteadyClock::now();
    const uint64_t emitted_at_m1 = SumCounts(worker_emitted);
    const int64_t m1_ms = NearestMinuteMs(SystemClock::now());
    const int64_t m2_ms = m1_ms + 60'000;
    minute1_ms.store(m1_ms, std::memory_order_release);

    // Wait for two complete UTC minutes (M1 and M2) to rotate and persist to ClickHouse.
    const auto finish_deadline = SteadyClock::now() + 150s;
    for (;;) {
        const auto stats = reporter->Stats();
        if (stats.insert_failures > 0) {
            std::cerr << "insert failure: " << stats.last_insert_error << '\n';
        }
        CHECK(stats.insert_failures == 0);
        if (stats.insert_successes >= 2) break;
        CHECK(SteadyClock::now() < finish_deadline);
        std::this_thread::sleep_for(10ms);
    }

    const auto m3_steady = SteadyClock::now();
    const uint64_t emitted_at_m3 = SumCounts(worker_emitted);
    const double active_seconds = std::chrono::duration<double>(m3_steady - m1_steady).count();
    const double emitted_qps =
        active_seconds > 0.0 ? static_cast<double>(emitted_at_m3 - emitted_at_m1) / active_seconds
                             : 0.0;

    stop_workers.store(true, std::memory_order_relaxed);
    for (auto& t : workers) t.join();
    const uint64_t emitted_total = SumCounts(worker_emitted);

    CHECK_OK(reporter->Close(10s));
    const auto stats = reporter->Stats();
    CHECK(boundary_sent.load(std::memory_order_relaxed) == kBoundaryKeys);
    CHECK(stats.insert_attempts == 2 && stats.insert_successes == 2 && stats.insert_failures == 0);
    CHECK(stats.dropped_queue_full_observations == 0 && stats.dropped_observations == 0);
    CHECK(stats.dropped_new_series == 0 && stats.invalid_intervals == 0);
    CHECK(stats.dropped_batches == 0 && stats.dropped_rows == 0);
    CHECK(stats.pending_batches == 0 && stats.pending_rows == 0 && stats.active_series == 0);
    CHECK(stats.last_insert_error.empty() && stats.last_insert_success_at.has_value());

    std::cout << "{"
              << "\"namespace\":\"" << namespace_name << "\","
              << "\"target_qps\":" << target_qps << ","
              << "\"pinned_qps\":" << pinned_qps << ","
              << "\"legacy_qps\":" << legacy_qps << ","
              << "\"minute1_ms\":" << m1_ms << ","
              << "\"minute2_ms\":" << m2_ms << ","
              << "\"active_seconds\":" << active_seconds << ","
              << "\"emitted_total\":" << emitted_total << ","
              << "\"emitted_active\":" << (emitted_at_m3 - emitted_at_m1) << ","
              << "\"emitted_qps\":" << emitted_qps << ","
              << "\"boundary_expected_count\":" << kBoundaryKeys << ","
              << "\"boundary_expected_sum\":" << boundary_sum.load(std::memory_order_acquire) << ","
              << "\"accepted_observations\":" << stats.accepted_observations << ","
              << "\"dropped_partial_window_observations\":"
              << stats.dropped_partial_window_observations << ","
              << "\"dropped_queue_full_observations\":" << stats.dropped_queue_full_observations
              << ","
              << "\"dropped_observations\":" << stats.dropped_observations << ","
              << "\"dropped_new_series\":" << stats.dropped_new_series << ","
              << "\"dropped_batches\":" << stats.dropped_batches << ","
              << "\"insert_successes\":" << stats.insert_successes << ","
              << "\"insert_failures\":" << stats.insert_failures
              << "}\n";
    return 0;
}
