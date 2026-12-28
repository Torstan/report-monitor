#include "report_api/reporter.h"
#include "test_support.h"

#include <atomic>
#include <sys/resource.h>
#include <thread>

using namespace std::chrono_literals;
using namespace report_api;

int main() {
    Config config{"ns", "service", {"https://[::1]:18080/prefix/"}};
    std::unique_ptr<Reporter> reporter;
    CHECK_OK(Reporter::Create(config, &reporter));
    CHECK(config.max_active_series == 0);
    CHECK_OK(reporter->Close());

    auto invalid = [](Config input) {
        std::unique_ptr<Reporter> reporter;
        CHECK(Reporter::Create(input, &reporter).code() == StatusCode::kInvalidArgument);
        CHECK(!reporter);
    };
    invalid({});
    for (const char* address : {"", "example.org", "host:0", "host:65536", "a b:9000",
                                "tcp://host:9000", "http://", "http:///host", "https://user@host",
                                "http://host?x=1", "http://host/#section", "http://host:99999", "http://host:0/api",
                                "http://host:", "https://host/invalid%xx"}) {
        auto bad = config;
        bad.http.endpoint = address;
        invalid(bad);
    }
    auto bad = config;
    bad.service_name.clear();
    invalid(bad);
    bad = config;
    bad.max_active_series = -1;
    invalid(bad);
    bad = config;
    bad.max_pending_batches = -1;
    invalid(bad);
    bad = config;
    bad.http.dial_timeout = -1ms;
    invalid(bad);
    bad = config;
    bad.http.request_timeout = -1ms;
    invalid(bad);
    for (size_t bad_cap : {size_t{1}, size_t{3}, size_t{1000}}) {
        bad = config;
        bad.spsc_ring_capacity = bad_cap;
        invalid(bad);
    }
    bad = config;
    bad.collector_poll_interval = -1us;
    invalid(bad);

    bad = config;
    for (const std::string& token : {std::string("line\rinjection"), std::string("line\ninjection"),
                                     std::string("nul\0injection", 13), std::string("ctrl\x01token"),
                                     std::string("del\x7ftoken")}) {
        bad.http.bearer_token = token;
        invalid(bad);
    }

    CHECK(Reporter::Create(config, nullptr).code() == StatusCode::kInvalidArgument);
    auto limited = config;
    limited.max_active_series = 2;
    limited.spsc_ring_capacity = 64;
    limited.collector_poll_interval = 50us;
    struct rlimit memlock_limit {};
    const bool can_mlock =
        (::getrlimit(RLIMIT_MEMLOCK, &memlock_limit) == 0 && memlock_limit.rlim_cur >= 65536);
    limited.lock_ring_memory = can_mlock;
    const auto main_tid = std::this_thread::get_id();
    std::atomic<int> collector_inits{0}, sender_inits{0};
    limited.worker_thread_init = [&](WorkerRole role) {
        CHECK(std::this_thread::get_id() != main_tid);
        if (role == WorkerRole::kCollector) ++collector_inits;
        else if (role == WorkerRole::kSender) ++sender_inits;
    };
    CHECK_OK(Reporter::Create(limited, &reporter));

    // RegisterSeries validation & idempotency.
    SeriesHandle h1{}, h2{}, h1_dup{}, h3{};
    CHECK(reporter->RegisterSeries("m1", {}, nullptr).code() == StatusCode::kInvalidArgument);
    CHECK(reporter->RegisterSeries("", {}, &h1).code() == StatusCode::kInvalidArgument);
    CHECK_OK(reporter->RegisterSeries("m1", {"a"}, &h1));
    CHECK(h1.valid());
    CHECK_OK(reporter->RegisterSeries("m1", {"a"}, &h1_dup));
    CHECK(h1 == h1_dup);
    CHECK_OK(reporter->RegisterSeries("m2", {"b"}, &h2));
    CHECK(h1 != h2);
    CHECK(!reporter->RegisterSeries("m3", {}, &h3).ok());

    // CreateThreadRecorder & ThreadRecorder edge cases.
    CHECK(reporter->CreateThreadRecorder(nullptr).code() == StatusCode::kInvalidArgument);
    std::unique_ptr<ThreadRecorder> recorder;
    CHECK_OK(reporter->CreateThreadRecorder(&recorder));
    CHECK(!recorder->Record(SeriesHandle{}, 10));  // invalid handle ignored
    CHECK(!recorder->Record(h1, -1));
    CHECK(reporter->Stats().invalid_intervals == 1);

    // Move semantics: moved-from recorder returns false safely; move-assign retires previous ring.
    ThreadRecorder moved = std::move(*recorder);
    CHECK(!recorder->Record(h1, 10));
    std::unique_ptr<ThreadRecorder> recorder2;
    CHECK_OK(reporter->CreateThreadRecorder(&recorder2));
    moved = std::move(*recorder2);
    CHECK(!recorder2->Record(h1, 10));

    reporter->Report(-1, "negative");
    CHECK(reporter->Stats().invalid_intervals == 2);
    CHECK(!reporter->Stats().last_insert_success_at);
    CHECK_OK(reporter->Close());
    CHECK(collector_inits.load() == 1 && sender_inits.load() == 1);

    // Calls after Close do not mutate counters or accept new registrations.
    CHECK(reporter->RegisterSeries("m_after", {}, &h3).code() == StatusCode::kCancelled);
    std::unique_ptr<ThreadRecorder> after_close_rec;
    CHECK(reporter->CreateThreadRecorder(&after_close_rec).code() == StatusCode::kCancelled);
    CHECK(!moved.Record(h1, -1));
    CHECK(!moved.Record(h1, 10));
    reporter->Report(-1, "after-close");
    reporter->Report(10, "after-close-new-key");
    CHECK(reporter->Stats().invalid_intervals == 2);
    CHECK(reporter->Stats().dropped_new_series == 0);

    // ThreadRecorder destroyed after Reporter must remain memory-safe.
    reporter.reset();
    CHECK(!moved.Record(h1, 42));
}
