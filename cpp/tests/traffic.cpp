#include "report_api/reporter.h"

#include <algorithm>
#include <atomic>
#include <charconv>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <exception>
#include <functional>
#include <future>
#include <iomanip>
#include <iostream>
#include <string_view>
#include <thread>
#include <vector>

namespace {
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;

constexpr uint64_t kDefaultQps = 1'000'000;
constexpr auto kTick = 10ms;
constexpr uint64_t kTicksPerSecond = 1s / kTick;
constexpr std::string_view kMetric = "user_req";

// The process can deliver SIGINT/SIGTERM on any of the SDK threads.
static_assert(std::atomic<bool>::is_always_lock_free);
std::atomic<bool> stop_requested{false};

void RequestStop(int) {
    stop_requested.store(true, std::memory_order_relaxed);
}

bool ParseQps(int argc, char* argv[], uint64_t& qps) {
    if (argc == 1) return true;
    const std::string_view arg = argv[1];
    const auto equals = arg.find('=');
    const auto flag = arg.substr(0, equals);
    if (flag != "--qps" && flag != "-qps") return false;
    std::string_view value;
    if (equals == arg.npos && argc == 3) value = argv[2];
    else if (equals != arg.npos && argc == 2) value = arg.substr(equals + 1);
    else return false;
    const char* end = value.data() + value.size();
    const auto result = std::from_chars(value.data(), end, qps);
    return result.ec == std::errc{} && result.ptr == end && qps > 0;
}

void PrintStats(const char* label, const report_api::ReporterStats& stats) {
    std::cout << label << " accepted_observations=" << stats.accepted_observations
              << " dropped_queue_full_observations=" << stats.dropped_queue_full_observations
              << " dropped_new_series=" << stats.dropped_new_series
              << " dropped_observations=" << stats.dropped_observations
              << " dropped_partial_window_observations=" << stats.dropped_partial_window_observations
              << " insert_successes=" << stats.insert_successes
              << " insert_failures=" << stats.insert_failures
              << " dropped_batches=" << stats.dropped_batches << std::endl;
}

inline uint64_t SplitMix64(uint64_t& state) noexcept {
    uint64_t z = (state += 0x9e3779b97f4a7c15ULL);
    z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ULL;
    z = (z ^ (z >> 27)) * 0x94d049bb133111ebULL;
    return z ^ (z >> 31);
}

void Produce(report_api::Reporter& reporter, uint64_t rate, unsigned worker,
             std::shared_future<Clock::time_point> start, std::atomic<uint64_t>& total) {
    uint64_t rng = static_cast<uint64_t>(worker) + 1;
    const report_api::Tags success{"succ"}, timeout{"fail", "timeout"}, upstream{"fail", "upstream"};
    const auto started = start.get();
    auto next = started + kTick;
    uint64_t remainder = 0;
    while (!stop_requested.load(std::memory_order_relaxed)) {
        std::this_thread::sleep_until(next);
        // Keep all threads on the same phase after a late wake. Skip missed ticks.
        const auto slot = (Clock::now() - started) / kTick;
        next = started + (slot + 1) * kTick;
        remainder += rate % kTicksPerSecond;
        const auto budget = rate / kTicksPerSecond + remainder / kTicksPerSecond;
        remainder %= kTicksPerSecond;
        uint64_t sent = 0;
        for (; sent < budget && !stop_requested.load(std::memory_order_relaxed); ++sent) {
            if (sent % 64 == 0 && Clock::now() >= next) break;
            const uint64_t result = SplitMix64(rng) % 20;
            if (result < 18) {
                const int64_t val = static_cast<int64_t>(5'000 + (SplitMix64(rng) % 245'001));
                reporter.Report(val, kMetric, success);
            } else {
                const int64_t val = static_cast<int64_t>(100'000 + (SplitMix64(rng) % 900'001));
                reporter.Report(val, kMetric, result == 18 ? timeout : upstream);
            }
        }
        total.fetch_add(sent, std::memory_order_relaxed);
    }
}

bool RunTraffic(report_api::Reporter& reporter, uint64_t qps) {
    const unsigned worker_count = std::clamp<uint64_t>(qps / kTicksPerSecond, 1, 20);
    std::promise<Clock::time_point> start;
    auto shared_start = start.get_future().share();
    std::atomic<uint64_t> total{0};
    std::vector<std::thread> workers;
    try {
        workers.reserve(worker_count);
        for (unsigned worker = 0; worker < worker_count; ++worker) {
            const auto rate = qps / worker_count + (worker < qps % worker_count);
            workers.emplace_back(Produce, std::ref(reporter), rate, worker, shared_start, std::ref(total));
        }
    } catch (const std::exception& e) {
        std::cerr << "start traffic workers: " << e.what() << '\n';
        stop_requested.store(true);
    }
    const auto started = Clock::now();
    start.set_value(started);
    auto last_stats = started;
    uint64_t last_total = 0;
    while (!stop_requested.load(std::memory_order_relaxed)) {
        std::this_thread::sleep_for(50ms);
        const auto now = Clock::now();
        if (now - last_stats >= 10s) {
            const auto seconds = std::chrono::duration<double>(now - last_stats).count();
            const auto count = total.load(std::memory_order_relaxed);
            std::cout << "traffic stats: target_qps=" << qps << " actual_qps=" << (count - last_total) / seconds
                      << " total_reports=" << count << std::endl;
            PrintStats("reporter stats:", reporter.Stats());
            last_stats = now;
            last_total = count;
        }
    }
    for (auto& worker : workers) worker.join();
    const auto elapsed = std::chrono::duration<double>(Clock::now() - started).count();
    const auto count = total.load(std::memory_order_relaxed);
    std::cout << "traffic stopped: total_reports=" << count << " average_qps=" << (elapsed > 0 ? count / elapsed : 0)
              << std::endl;
    return workers.size() == worker_count;
}
}  // namespace

int main(int argc, char* argv[]) {
    uint64_t qps = kDefaultQps;
    if (argc == 2 && (std::string_view(argv[1]) == "--help" || std::string_view(argv[1]) == "-h")) {
        std::cout << "Usage: report_api_traffic [--qps N | -qps N]\nTarget Report calls per second (default "
                  << kDefaultQps << ")\n";
        return 0;
    }
    if (!ParseQps(argc, argv, qps)) {
        std::cerr << "use --qps or -qps with a positive integer\n";
        return 2;
    }
    std::signal(SIGINT, RequestStop);
    std::signal(SIGTERM, RequestStop);
    const char* endpoint = std::getenv("INGEST_ENDPOINT");
    const char* token = std::getenv("HTTP_AUTH_TOKEN");
    report_api::Config config{"service", "test-report-server",
                              {endpoint && *endpoint ? endpoint : "http://localhost:18180", token ? token : ""}};
    std::unique_ptr<report_api::Reporter> reporter;
    auto status = report_api::Reporter::Create(config, &reporter);
    if (!status.ok()) {
        std::cerr << "create reporter: " << status.message() << '\n';
        return 1;
    }
    std::cout << std::fixed << std::setprecision(1)
              << "traffic started: namespace=" << config.namespace_name << " service=" << config.service_name
              << " metric=" << kMetric << " target_qps=" << qps << std::endl;
    const bool ran = RunTraffic(*reporter, qps);
    status = reporter->Close(std::chrono::seconds(10));
    PrintStats("final stats:", reporter->Stats());
    if (!status.ok()) std::cerr << "close reporter: " << status.message() << '\n';
    return status.ok() && ran ? 0 : 1;
}
