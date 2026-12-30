#include "reporter_internal.h"
#include "sender.h"
#include "test_support.h"

#include <algorithm>
#include <atomic>
#include <cstdlib>
#include <future>
#include <thread>
#include <unistd.h>

using namespace std::chrono_literals;
using namespace report_api;
using namespace report_api::detail;

namespace {
struct Writer : BatchWriter {
    using WriteFn = std::function<WriteOutcome(const PendingBatch&)>;
    WriteFn write;
    int& closes;
    Status on_close;
    std::function<void()> abort;
    bool* destroyed = nullptr;

    Writer(WriteFn fn, int& close_count, Status result = {})
        : write(std::move(fn)), closes(close_count), on_close(std::move(result)) {}
    ~Writer() override { if (destroyed) *destroyed = true; }
    WriteOutcome Write(const PendingBatch& batch) override { return write(batch); }
    void Abort() override { if (abort) abort(); }
    Status Close() override { ++closes; return on_close; }
};

template<class Predicate>
void WaitUntil(Predicate ready) {
    auto deadline = std::chrono::steady_clock::now() + 3s;
    while (!ready()) {
        CHECK(std::chrono::steady_clock::now() < deadline);
        std::this_thread::sleep_for(1ms);
    }
}

// Drive the rotation clock without changing process time. The reporter's
// stop wait remains active even when the test has not advanced a boundary.
struct Clock {
    std::atomic<int64_t> now{30'000}, waiting_at{-1};
    std::atomic<bool> tick{false};
    int64_t observed = 0;  // rotation owner only

    WorkerTiming Timing() {
        return {[this] { return observed = now.load(); },
                [this](auto, const auto& stop) {
                    waiting_at.store(observed);
                    while (!tick.exchange(false)) if (stop(1ms)) return true;
                    return false;
                }, {}};
    }
    void Advance(int64_t value) {
        now.store(value);
        tick.store(true);
        WaitUntil([&] { return waiting_at.load() == value; });
    }
};

Config ConfigForTest() { return {"ns", "svc", {"http://localhost:1"}}; }

void DefaultsAndRuntimeMetadata() {
    auto config = ConfigForTest();
    CHECK_OK(NormalizeConfig(config));
    CHECK(config.max_active_series == 2000 && config.max_pending_batches == 10);
    CHECK(config.http.dial_timeout == 5s && config.http.request_timeout == 5s);
    CHECK(config.spsc_ring_capacity == kDefaultSpscRingCapacity);
    CHECK(config.collector_poll_interval == kDefaultCollectorPollInterval);

    CHECK(::setenv("APP_ENV", "at-create", 1) == 0);
    auto metadata = ReadRuntimeMetadata([](char*, size_t) { return -1; });
    CHECK(::unsetenv("APP_ENV") == 0);
    CHECK(metadata.host.empty() && metadata.env == "at-create");
}

void RetryAndEviction() {
    StatsCounters stats;
    std::vector<std::chrono::milliseconds> delays;
    std::vector<std::string> writes;
    int closes = 0;
    auto writer = std::make_unique<Writer>([&](const PendingBatch& batch) -> WriteOutcome {
        writes.push_back(batch.flush_id);
        if (batch.flush_id == "busy") return {{StatusCode::kIoError, "unavailable"}, true};
        if (batch.flush_id == "invalid") return {{StatusCode::kProtocolError, "HTTP 400"}, false};
        return {};
    }, closes);
    SenderCore sender(3, stats, std::move(writer), [&](auto delay) { delays.push_back(delay); return 0ms; });
    sender.Enqueue({"old", std::vector<MetricRow>(3)});
    sender.Enqueue({"busy", std::vector<MetricRow>(2)});
    sender.Enqueue({"invalid", std::vector<MetricRow>(4)});
    sender.Enqueue({"good", std::vector<MetricRow>(1)});
    sender.CloseQueue();
    CHECK_OK(sender.Run());
    CHECK(closes == 1 && writes.size() == 9 && writes.back() == "good");
    CHECK(std::count(writes.begin(), writes.end(), "busy") == 7);
    CHECK(std::count(writes.begin(), writes.end(), "invalid") == 1);
    CHECK((delays == std::vector<std::chrono::milliseconds>{1s, 2s, 4s, 8s, 16s, 30s}));
    auto s = stats.Snapshot();
    CHECK(s.pending_batches == 0 && s.pending_rows == 0);
    CHECK(s.dropped_batches == 3 && s.dropped_rows == 9);
    CHECK(s.insert_attempts == 9 && s.insert_failures == 8 && s.insert_successes == 1);
    CHECK(s.last_insert_success_at && s.last_insert_error.empty());
}

void CloseAtBoundaryAndMissedMinute() {
    Clock clock;
    std::vector<PendingBatch> written;
    int closes = 0;
    auto writer = std::make_unique<Writer>([&](const PendingBatch& batch) {
        written.push_back(batch);
        return WriteOutcome{};
    }, closes);
    std::unique_ptr<Reporter> reporter;
    CHECK_OK(ReporterFactory::Create(ConfigForTest(), std::move(writer), clock.Timing(), &reporter));
    reporter->Report(1, "startup");
    const auto warmup = reporter->Stats();
    CHECK(warmup.accepted_observations == 0 && warmup.dropped_partial_window_observations == 0);
    clock.Advance(60'000);
    reporter->Report(2, "missed");
    clock.Advance(180'000);
    reporter->Report(3, "partial");
    clock.Advance(240'000);
    reporter->Report(4, "complete", {"a", "b"});
    // Stop wakes rotation at the boundary before its timer fires.
    clock.now.store(300'000);
    CHECK_OK(reporter->Close(-1ms));
    CHECK_OK(reporter->Close(0ms));
    CHECK(closes == 1 && written.size() == 1 && written[0].rows.size() == 1);
    const auto& token = written[0].flush_id;
    CHECK(token.size() == 36 && token[14] == '4' && std::string("89ab").find(token[19]) != std::string::npos);
    const auto& row = written[0].rows[0];
    CHECK(row.key.metric_name == "complete" && row.key.tags[1] == "b");
    CHECK(row.timestamp_ms_utc == 240'000 && row.sum == 4 && row.count == 1);
    CHECK(reporter->Stats().dropped_partial_window_observations == 2);
}

void QueuedCallsOwnTheirInputs() {
    Clock clock;
    std::atomic<bool> paused{false}, release{false};
    auto timing = clock.Timing();
    const auto wait = timing.rotation_wait;
    timing.rotation_wait = [&](auto delay, const auto& stop) {
        if (clock.observed == 60'000) {
            paused.store(true);
            while (!release.load()) std::this_thread::yield();
        }
        return wait(delay, stop);
    };
    int closes = 0;
    std::vector<MetricRow> rows;
    auto writer = std::make_unique<Writer>([&](const auto& batch) {
        rows = batch.rows;
        return WriteOutcome{};
    }, closes);
    std::unique_ptr<Reporter> reporter;
    CHECK_OK(ReporterFactory::Create(ConfigForTest(), std::move(writer), timing, &reporter));
    clock.now.store(60'000);
    clock.tick.store(true);
    WaitUntil([&] { return paused.load(); });
    const std::string original(80, 'a');
    std::string metric = original;
    Tags tags{original};
    reporter->Report(7, metric, tags);
    metric[0] = tags[0][0] = 'b';
    constexpr uint64_t load = 65'536;
    for (uint64_t i = 0; i < load; ++i) reporter->Report(1, "flood");
    reporter->Report(1, "after-full");
    const auto full = reporter->Stats().dropped_queue_full_observations;
    CHECK(full == load + 2 - kDefaultSpscRingCapacity);
    CHECK(reporter->Stats().accepted_observations == 0);
    release.store(true);
    clock.now.store(120'000);
    CHECK_OK(reporter->Close());
    CHECK(rows.size() == 2 && rows[0].count == 1 && rows[0].sum == 7);
    CHECK(rows[0].key.metric_name == original && rows[0].key.tags[0] == original);
    CHECK(rows[1].key.metric_name == "flood" && rows[1].sum == rows[1].count);
    CHECK(reporter->Stats().accepted_observations == 1 + rows[1].count);
    CHECK(reporter->Stats().accepted_observations + full == load + 2);
}

void TimeoutRetainsPending(bool during_write) {
    Clock clock;
    int closes = 0;
    std::atomic<bool> blocked{false};
    auto timing = clock.Timing();
    bool writer_destroyed = false;
    std::promise<void> abort;
    auto cancelled = abort.get_future();
    auto writer = std::make_unique<Writer>([&](const PendingBatch&) -> WriteOutcome {
        if (during_write) {
            blocked.store(true);
            CHECK(cancelled.wait_for(3s) == std::future_status::ready);
            return {{StatusCode::kCancelled, "delivery cancelled"}, false};
        }
        return {{StatusCode::kIoError, "insert rejected"}, true};
    }, closes, Status{StatusCode::kIoError, "writer close failed"});
    writer->abort = [&] { abort.set_value(); };
    writer->destroyed = &writer_destroyed;
    timing.retry_delay = [&](auto) { blocked.store(true); return 60s; };
    auto config = ConfigForTest();
    config.max_pending_batches = 1;
    std::unique_ptr<Reporter> reporter;
    CHECK_OK(ReporterFactory::Create(config, std::move(writer), timing, &reporter));
    clock.Advance(60'000);
    reporter->Report(1, "in-flight");
    clock.Advance(120'000);
    WaitUntil([&] { return blocked.load(); });
    reporter->Report(1, "evicted");
    clock.Advance(180'000);
    reporter->Report(1, "queued-a");
    reporter->Report(2, "queued-b");
    clock.Advance(240'000);
    reporter->Report(3, "final-partial");
    auto start = std::chrono::steady_clock::now();
    auto status = reporter->Close(20ms);
    CHECK(std::chrono::steady_clock::now() - start < 2s);
    CHECK(status.code() == StatusCode::kTimeout);
    CHECK(status.message().find("2 unsent batches") != std::string::npos);
    CHECK(status.message().find("writer close failed") != std::string::npos);
    if (!during_write) CHECK(status.message().find("insert rejected") != std::string::npos);
    CHECK(reporter->Close(-1ms).message() == status.message());
    auto s = reporter->Stats();
    CHECK(s.pending_batches == 2 && s.pending_rows == 3);
    CHECK(s.dropped_batches == 1 && s.dropped_rows == 1);
    CHECK(s.dropped_partial_window_observations == 1 && closes == 1 && writer_destroyed);
}

void ConcurrentClose() {
    Clock clock;
    int closes = 0;
    auto writer = std::make_unique<Writer>([](auto&) { return WriteOutcome{}; }, closes);
    std::unique_ptr<Reporter> reporter;
    CHECK_OK(ReporterFactory::Create(ConfigForTest(), std::move(writer), clock.Timing(), &reporter));
    clock.Advance(60'000);
    std::vector<std::thread> callers;
    std::atomic<bool> start{false};
    for (int i = 0; i < 6; ++i) {
        callers.emplace_back([&] {
            while (!start.load()) std::this_thread::yield();
            for (int j = 0; j < 500; ++j) reporter->Report(j, "request");
            CHECK_OK(reporter->Close());
        });
    }
    start.store(true);
    for (auto& t : callers) t.join();
    CHECK(closes == 1 && reporter->Stats().active_series == 0);
    CHECK(reporter->Stats().accepted_observations >= 500);
}

void SparseInputWakesCollector() {
    Clock clock;
    auto timing = clock.Timing();
    const auto initial_wait = timing.rotation_wait;
    timing.rotation_wait = [&](auto delay, const auto& stop) {
        if (clock.observed != 60'000) return initial_wait(delay, stop);
        clock.waiting_at.store(60'000);
        return stop(delay);  // Use the production minute-long wait once recording starts.
    };
    int closes = 0;
    auto writer = std::make_unique<Writer>([](auto&) { return WriteOutcome{}; }, closes);
    std::unique_ptr<Reporter> reporter;
    CHECK_OK(ReporterFactory::Create(ConfigForTest(), std::move(writer), timing, &reporter));
    clock.Advance(60'000);
    for (uint64_t n = 1; n <= 4; ++n) {
        reporter->Report(7, "sparse");
        WaitUntil([&] { return reporter->Stats().accepted_observations == n; });
    }
    CHECK_OK(reporter->Close());
}

void TimerExpiryAfterClockCorrection() {
    Clock clock;
    int closes = 0;
    std::vector<MetricRow> rows;
    auto writer = std::make_unique<Writer>([&](const PendingBatch& batch) {
        rows.insert(rows.end(), batch.rows.begin(), batch.rows.end());
        return WriteOutcome{};
    }, closes);
    std::unique_ptr<Reporter> reporter;
    CHECK_OK(ReporterFactory::Create(ConfigForTest(), std::move(writer), clock.Timing(), &reporter));
    clock.Advance(60'000);
    reporter->Report(7, "before-clock-correction");
    // A full relative timer expired. A wall-clock correction put the observed
    // time just before its nominal boundary. The reporter closes the elapsed window.
    clock.Advance(119'999);
    reporter->Report(11, "after-expiry");
    CHECK_OK(reporter->Close());
    CHECK(rows.size() == 1 && rows.front().sum == 7 && rows.front().timestamp_ms_utc == 60'000);
    CHECK(reporter->Stats().dropped_partial_window_observations == 1);
}

void EarlyTimerExpiryDoesNotScheduleMicroWindow() {
    Clock clock;
    auto timing = clock.Timing();
    const auto base_wait = timing.rotation_wait;
    std::vector<std::chrono::milliseconds> delays;
    std::mutex delays_mu;
    timing.rotation_wait = [&](auto delay, const auto& stop) {
        {
            std::lock_guard lock(delays_mu);
            delays.push_back(delay);
        }
        return base_wait(delay, stop);
    };
    int closes = 0;
    std::vector<MetricRow> rows;
    auto writer = std::make_unique<Writer>([&](const PendingBatch& batch) {
        rows.insert(rows.end(), batch.rows.begin(), batch.rows.end());
        return WriteOutcome{};
    }, closes);
    std::unique_ptr<Reporter> reporter;
    CHECK_OK(ReporterFactory::Create(ConfigForTest(), std::move(writer), timing, &reporter));
    clock.Advance(60'000);
    reporter->Report(7, "win1");
    // Simulate a 1 ms early wake (steady_clock vs system_clock drift / truncation).
    // The reporter must close [60'000, 120'000) and schedule the next boundary at 180'000
    // (~60 s later), NOT reschedule 120'000 just 1 ms away.
    clock.Advance(119'999);
    {
        std::lock_guard lock(delays_mu);
        CHECK(!delays.empty());
        CHECK(delays.back() >= 59s);
    }
    reporter->Report(11, "win2");
    clock.Advance(180'000);
    CHECK_OK(reporter->Close());
    CHECK(rows.size() == 2);
    CHECK(rows[0].key.metric_name == "win1" && rows[0].timestamp_ms_utc == 60'000 && rows[0].sum == 7);
    CHECK(rows[1].key.metric_name == "win2" && rows[1].timestamp_ms_utc == 120'000 && rows[1].sum == 11);
}

void SteadyTimerWakesAcrossBackwardStep() {
    // Use the production condition-variable timer. A 60 s wall-clock rollback
    // during the initial 50 ms sleep must not delay activation of the window.
    std::atomic<int64_t> wall_ms{119'950};
    WorkerTiming timing{[&] { return wall_ms.load(); }, {}, {}};
    int closes = 0;
    auto writer = std::make_unique<Writer>([](auto&) { return WriteOutcome{}; }, closes);
    std::unique_ptr<Reporter> reporter;
    CHECK_OK(ReporterFactory::Create(ConfigForTest(), std::move(writer), timing, &reporter));
    wall_ms.store(59'950);
    const auto limit = std::chrono::steady_clock::now() + 500ms;
    do {
        reporter->Report(1, "clock-rollback");
        CHECK(std::chrono::steady_clock::now() < limit);
        std::this_thread::sleep_for(1ms);
    } while (!reporter->Stats().accepted_observations);
    CHECK_OK(reporter->Close());
    CHECK(closes == 1);
}

void ThreadRecorderAndRetiredRingCounters() {
    Clock clock;
    int closes = 0;
    std::vector<MetricRow> rows;
    auto writer = std::make_unique<Writer>([&](const PendingBatch& batch) {
        rows.insert(rows.end(), batch.rows.begin(), batch.rows.end());
        return WriteOutcome{};
    }, closes);

    auto config = ConfigForTest();
    config.spsc_ring_capacity = 64;
    std::unique_ptr<Reporter> reporter;
    CHECK_OK(ReporterFactory::Create(config, std::move(writer), clock.Timing(), &reporter));

    SeriesHandle h_order{}, h_mem{};
    CHECK_OK(reporter->RegisterSeries("order_submit", {"sse", "succ"}, &h_order));
    CHECK_OK(reporter->RegisterSeries("memory_mb", {"engine"}, &h_mem));

    // Advance into an open recording window.
    clock.Advance(60'000);

    // Spawn 4 short-lived threads that attach ThreadRecorders, write valid + invalid samples,
    // and exit BEFORE rotation. Collector must drain everything and preserve retired counters.
    constexpr int workers = 4;
    constexpr int per_worker = 40;
    std::vector<std::thread> threads;
    for (int i = 0; i < workers; ++i) {
        threads.emplace_back([&, i] {
            std::unique_ptr<ThreadRecorder> rec;
            CHECK_OK(reporter->CreateThreadRecorder(&rec));
            CHECK(!rec->Record(h_order, -5));  // invalid counter on retired ring
            for (int j = 0; j < per_worker; ++j) {
                CHECK(rec->Record(h_order, 10 + i));
            }
            CHECK(rec->Record(h_mem, 512));
            // rec destructs and retires ring when thread exits.
        });
    }
    for (auto& t : threads) t.join();

    // Also mix in a legacy Report() call for the same pre-registered series.
    reporter->Report(100, "order_submit", {"sse", "succ"});

    // Rotate window and close.
    clock.now.store(120'000);
    CHECK_OK(reporter->Close(-1ms));

    CHECK(rows.size() == 2);
    // Sorted alphabetically: memory_mb < order_submit
    CHECK(rows[0].key.metric_name == "memory_mb" && rows[0].count == workers &&
          rows[0].sum == workers * 512);
    int64_t expected_order_sum = 100;
    for (int i = 0; i < workers; ++i) expected_order_sum += per_worker * (10 + i);
    CHECK(rows[1].key.metric_name == "order_submit" && rows[1].count == workers * per_worker + 1 &&
          rows[1].sum == expected_order_sum);
    const auto s = reporter->Stats();
    CHECK(s.invalid_intervals == workers);
    CHECK(s.accepted_observations == static_cast<uint64_t>(workers * (per_worker + 1) + 1));
    CHECK(s.dropped_queue_full_observations == 0);
}

void ThreadRecorderSaturationAndRetiredDropAccounting() {
    Clock clock;
    std::atomic<bool> paused{false}, release{false};
    auto timing = clock.Timing();
    const auto wait = timing.rotation_wait;
    timing.rotation_wait = [&](auto delay, const auto& stop) {
        if (clock.observed == 60'000) {
            paused.store(true);
            while (!release.load()) std::this_thread::yield();
        }
        return wait(delay, stop);
    };
    int closes = 0;
    std::vector<MetricRow> rows;
    auto writer = std::make_unique<Writer>([&](const PendingBatch& batch) {
        rows.insert(rows.end(), batch.rows.begin(), batch.rows.end());
        return WriteOutcome{};
    }, closes);
    auto config = ConfigForTest();
    config.spsc_ring_capacity = 32;
    std::unique_ptr<Reporter> reporter;
    CHECK_OK(ReporterFactory::Create(config, std::move(writer), timing, &reporter));
    SeriesHandle h{};
    CHECK_OK(reporter->RegisterSeries("burst", {"spsc"}, &h));

    clock.now.store(60'000);
    clock.tick.store(true);
    WaitUntil([&] { return paused.load(); });

    std::thread producer([&] {
        std::unique_ptr<ThreadRecorder> rec;
        CHECK_OK(reporter->CreateThreadRecorder(&rec));
        for (int i = 0; i < 100; ++i) rec->Record(h, 7);
    });
    producer.join();

    // Even before collector unpauses, retired ring's drop counter must be immediately visible.
    CHECK(reporter->Stats().dropped_queue_full_observations == 68);
    release.store(true);
    clock.now.store(120'000);
    CHECK_OK(reporter->Close(-1ms));

    CHECK(rows.size() == 1 && rows[0].count == 32 && rows[0].sum == 32 * 7);
    const auto s = reporter->Stats();
    CHECK(s.accepted_observations == 32 && s.dropped_queue_full_observations == 68);
}

void ConcurrentThreadRecordersAndClose() {
    Clock clock;
    int closes = 0;
    auto writer = std::make_unique<Writer>([](auto&) { return WriteOutcome{}; }, closes);
    auto config = ConfigForTest();
    config.spsc_ring_capacity = 256;
    config.collector_poll_interval = 50us;
    std::unique_ptr<Reporter> reporter;
    CHECK_OK(ReporterFactory::Create(config, std::move(writer), clock.Timing(), &reporter));
    clock.Advance(60'000);

    SeriesHandle h{};
    CHECK_OK(reporter->RegisterSeries("order_match", {"sse"}, &h));

    std::atomic<bool> start{false};
    std::vector<std::thread> threads;
    std::unique_ptr<ThreadRecorder> survivor;
    CHECK_OK(reporter->CreateThreadRecorder(&survivor));

    for (int i = 0; i < 6; ++i) {
        threads.emplace_back([&, i] {
            while (!start.load(std::memory_order_acquire)) std::this_thread::yield();
            std::unique_ptr<ThreadRecorder> rec;
            if (reporter->CreateThreadRecorder(&rec).ok()) {
                for (int j = 0; j < 2'000; ++j) {
                    rec->Record(h, j);
                    if ((j & 63) == 0) {
                        SeriesHandle dyn{};
                        (void)reporter->RegisterSeries("dyn_" + std::to_string(i), {"t"}, &dyn);
                        (void)reporter->Stats();
                    }
                }
            }
            if (i == 0) CHECK_OK(reporter->Close());
        });
    }
    start.store(true, std::memory_order_release);
    for (auto& t : threads) t.join();
    CHECK_OK(reporter->Close());
    CHECK(closes == 1);
    reporter.reset();
    // Survivor ThreadRecorder outlives Reporter and destructs safely.
    CHECK(!survivor->Record(h, 1));
    survivor.reset();
}

void WorkerInitExceptionClosesCleanly() {
    Clock clock;
    int closes = 0;
    auto writer = std::make_unique<Writer>([](auto&) { return WriteOutcome{}; }, closes);
    auto config = ConfigForTest();
    config.worker_thread_init = [](WorkerRole role) {
        if (role == WorkerRole::kSender) throw std::runtime_error("affinity failed");
    };
    std::unique_ptr<Reporter> reporter;
    CHECK_OK(ReporterFactory::Create(config, std::move(writer), clock.Timing(), &reporter));
    const auto st = reporter->Close(2s);
    CHECK(st.code() == StatusCode::kInternal);
    CHECK(st.message().find("affinity failed") != std::string::npos);
}

}  // namespace

int main() {
    DefaultsAndRuntimeMetadata();
    RetryAndEviction();
    QueuedCallsOwnTheirInputs();
    CloseAtBoundaryAndMissedMinute();
    TimeoutRetainsPending(true);
    TimeoutRetainsPending(false);
    ConcurrentClose();
    SparseInputWakesCollector();
    TimerExpiryAfterClockCorrection();
    EarlyTimerExpiryDoesNotScheduleMicroWindow();
    SteadyTimerWakesAcrossBackwardStep();
    ThreadRecorderAndRetiredRingCounters();
    ThreadRecorderSaturationAndRetiredDropAccounting();
    ConcurrentThreadRecordersAndClose();
    WorkerInitExceptionClosesCleanly();
}
