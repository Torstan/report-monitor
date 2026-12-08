#include "http_writer.h"
#include "reporter_internal.h"
#include "test_support.h"

#include <chrono>
#include <cstdlib>
#include <iostream>
#include <thread>

using namespace std::chrono_literals;
using namespace report_api;
using namespace report_api::detail;

namespace {

void WriteBatches(const Config& config, int64_t minute_ms, char** tokens) {
    CurlHttpWriter writer(config, "writer-host", "writer-env");
    Accumulator zero, overflow;
    CHECK(zero.Observe(0).recorded);
    CHECK(overflow.Observe(100'000'001).overflow);
    Tags tags{"succ", "two", "three", "four", "five"};
    MetricRow zero_row = zero.Snapshot({"zero", tags}, minute_ms + 250);
    MetricRow overflow_row = overflow.Snapshot({"overflow", tags}, minute_ms + 250);
    MetricRow outside = zero.Snapshot({"outside", tags}, minute_ms + 750);
    // Use different instance counts to exercise weighted dashboard aggregation.
    MetricRow a{{"request", {"succ", "a"}}, 100, 2, 10, 40, 90, 95, 100, 0, minute_ms};
    MetricRow b{{"request", {"succ", "b"}}, 900, 3, 20, 180, 200, 250, 500, 0, minute_ms};
    PendingBatch batch{tokens[0], {zero_row, overflow_row, outside, a, b}};
    CHECK_OK(writer.Write(batch).status);
    CHECK_OK(writer.Write(batch).status);

    // Identical contents with independent tokens must be stored twice.
    zero_row.key.metric_name = "token-control";
    for (const char* token : {tokens[1], tokens[2]}) {
        CHECK_OK(writer.Write({token, {zero_row}}).status);
    }
    CHECK_OK(writer.Close());
}

void ReportFullMinute(const Config& config) {
    std::unique_ptr<Reporter> reporter;
    CHECK_OK(Reporter::Create(config, &reporter));
    auto deadline = std::chrono::steady_clock::now() + 70s;
    while (reporter->Stats().accepted_observations == 0) {
        reporter->Report(0, "window_probe");
        CHECK(std::chrono::steady_clock::now() < deadline);
        std::this_thread::sleep_for(50ms);
    }
    const auto minute = std::chrono::floor<std::chrono::minutes>(std::chrono::system_clock::now());
    reporter->Report(7, "live", {"succ"});
    deadline = std::chrono::steady_clock::now() + 70s;
    for (;;) {
        const auto stats = reporter->Stats();
        if (stats.insert_successes) break;
        if (stats.insert_failures) std::cerr << "live INSERT: " << stats.last_insert_error << '\n';
        CHECK(stats.insert_failures == 0 && std::chrono::steady_clock::now() < deadline);
        std::this_thread::sleep_for(50ms);
    }
    const auto complete = reporter->Stats().accepted_observations;
    CHECK(complete >= 2);
    reporter->Report(99, "closing-partial");
    CHECK_OK(reporter->Close());
    const auto stats = reporter->Stats();
    CHECK(stats.accepted_observations == complete + 1 && stats.dropped_partial_window_observations == 1);
    CHECK(stats.dropped_queue_full_observations == 0);
    CHECK(stats.active_series == 0 && stats.pending_batches == 0 && stats.pending_rows == 0);
    CHECK(stats.insert_attempts == 1 && stats.insert_failures == 0 && stats.insert_successes == 1);
    CHECK(stats.dropped_batches == 0 && stats.last_insert_error.empty() && stats.last_insert_success_at);
    std::cout << std::chrono::duration_cast<std::chrono::milliseconds>(minute.time_since_epoch()).count() << '\n';
}

}  // namespace

int main(int argc, char** argv) {
    const char* address = std::getenv("REPORT_API_TEST_INGEST_URL");
    if (!address || !*address) return 77;
    CHECK(argc >= 3);
    Config config;
    config.namespace_name = argv[2];
    config.http.endpoint = address;
    if (const char* token = std::getenv("REPORT_API_TEST_BEARER_TOKEN")) config.http.bearer_token = token;
    if (std::string_view(argv[1]) == "write") {
        CHECK(argc == 7);
        config.service_name = "cpp-writer";
        CHECK_OK(NormalizeConfig(config));
        WriteBatches(config, std::stoll(argv[3]), argv + 4);
    } else {
        CHECK(std::string_view(argv[1]) == "report" && argc == 3);
        config.service_name = "cpp-reporter";
        ReportFullMinute(config);
    }
}
