#include "reporter_internal.h"
#include "observation_ingress.h"

#include <unistd.h>

#include <algorithm>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <thread>

namespace report_api::detail {

Status NormalizeConfig(Config& config) {
    if (config.namespace_name.empty() || config.service_name.empty())
        return {StatusCode::kInvalidArgument, "namespace and service name are required"};
    auto status = ValidateEndpoint(config.http.endpoint);
    if (!status.ok()) return status;
    if (std::any_of(config.http.bearer_token.begin(), config.http.bearer_token.end(),
                    [](unsigned char c) { return c < 0x20 || c == 0x7f; }))
        return {StatusCode::kInvalidArgument, "invalid character in HTTP bearer token"};
    if (config.max_active_series < 0 || config.max_pending_batches < 0)
        return {StatusCode::kInvalidArgument, "series and batch limits cannot be negative"};
    if (config.http.dial_timeout.count() < 0 || config.http.request_timeout.count() < 0)
        return {StatusCode::kInvalidArgument, "HTTP timeouts cannot be negative"};
    if (config.spsc_ring_capacity != 0 &&
        (config.spsc_ring_capacity < 2 ||
         (config.spsc_ring_capacity & (config.spsc_ring_capacity - 1)) != 0))
        return {StatusCode::kInvalidArgument, "spsc_ring_capacity must be a power of two at least 2"};
    if (config.collector_poll_interval.count() < 0)
        return {StatusCode::kInvalidArgument, "collector_poll_interval cannot be negative"};
    if (!config.max_active_series) config.max_active_series = kDefaultMaxActiveSeries;
    if (!config.max_pending_batches) config.max_pending_batches = kDefaultMaxPendingBatches;
    if (!config.http.dial_timeout.count()) config.http.dial_timeout = kDefaultTimeout;
    if (!config.http.request_timeout.count()) config.http.request_timeout = kDefaultTimeout;
    if (!config.spsc_ring_capacity) config.spsc_ring_capacity = kDefaultSpscRingCapacity;
    if (!config.collector_poll_interval.count())
        config.collector_poll_interval = kDefaultCollectorPollInterval;
    return {};
}

RuntimeMetadata ReadRuntimeMetadata(int (*hostname)(char*, size_t)) {
    RuntimeMetadata metadata;
    char host[256]{};
    if (hostname(host, sizeof(host)) == 0 && std::memchr(host, '\0', sizeof(host))) {
        metadata.host = host;
    } else {
        std::fprintf(stderr, "report-api: could not read the complete hostname, using empty host\n");
    }
    if (const char* env = std::getenv("APP_ENV")) metadata.env = env;
    return metadata;
}

}  // namespace report_api::detail

namespace report_api {
using namespace detail;
using namespace std::chrono;

namespace {
constexpr int64_t kMinuteMs = 60'000;
constexpr int64_t kMaxEarlySlewMs = 1'000;

int64_t NowMs() {
    return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}

int64_t NextMinuteMs(int64_t now) {
    return (floor<minutes>(milliseconds(now)) + minutes(1)) / milliseconds(1);
}

Status EnqueueWindow(SenderCore& sender, std::vector<MetricRow> rows) {
    if (rows.empty()) return {};
    unsigned char bytes[16];
    std::ifstream random("/dev/urandom", std::ios::binary);
    if (!random.read(reinterpret_cast<char*>(bytes), sizeof(bytes)))
        return {StatusCode::kInternal, "cannot generate batch UUID"};
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    constexpr char hex[] = "0123456789abcdef";
    std::string id;
    id.reserve(36);
    for (int i = 0; i < 16; ++i) {
        if (i == 4 || i == 6 || i == 8 || i == 10) id += '-';
        id += hex[bytes[i] >> 4];
        id += hex[bytes[i] & 15];
    }
    sender.Enqueue({std::move(id), std::move(rows)});
    return {};
}

steady_clock::time_point DeadlineAfter(milliseconds budget) {
    const auto now = steady_clock::now();
    if (budget >= duration_cast<milliseconds>(steady_clock::time_point::max() - now))
        return steady_clock::time_point::max();
    return now + budget;
}
}  // namespace

ThreadRecorder::ThreadRecorder(std::shared_ptr<SpscRing> ring) noexcept : ring_(std::move(ring)) {}

ThreadRecorder::~ThreadRecorder() {
    if (ring_) ring_->Retire();
}

ThreadRecorder::ThreadRecorder(ThreadRecorder&&) noexcept = default;

ThreadRecorder& ThreadRecorder::operator=(ThreadRecorder&& other) noexcept {
    if (this != &other) {
        if (ring_) ring_->Retire();
        ring_ = std::move(other.ring_);
    }
    return *this;
}

bool ThreadRecorder::Record(SeriesHandle handle, int64_t value) noexcept {
    return ring_ && ring_->TryPush(handle.id, value);
}

struct Reporter::Impl {
    Impl(const Config& cfg, std::unique_ptr<BatchWriter> writer, RetryDelay retry_delay)
        : ingress(static_cast<size_t>(cfg.max_active_series), cfg.spsc_ring_capacity, stats,
                  cfg.lock_ring_memory),
          windows(cfg.max_active_series, stats),
          sender(std::make_unique<SenderCore>(cfg.max_pending_batches, stats, std::move(writer),
                                              std::move(retry_delay))),
          poll_interval(cfg.collector_poll_interval),
          worker_thread_init(cfg.worker_thread_init) {}

    StatsCounters stats;
    ObservationIngress ingress;
    WindowManager windows;
    std::unique_ptr<SenderCore> sender;
    microseconds poll_interval;
    std::function<void(WorkerRole)> worker_thread_init;
    ObservationIngress::Phase phase = ObservationIngress::Phase::warming;  // Collector thread only.
    std::thread rotation_thread, sender_thread;
    std::mutex state_mu, close_mu;
    std::condition_variable state_changed;
    bool sender_done = false;
    Status rotation_status, sender_status, close_status;

    void Stop() {
        {
            std::lock_guard lock(state_mu);
            ingress.MarkClosed();
        }
        state_changed.notify_all();
    }

    Status Rotate(const WorkerTiming& timing, int64_t boundary, steady_clock::time_point due) {
        const WaitForStop wait_for_stop = [&](milliseconds delay) {
            const auto deadline = steady_clock::now() + delay;
            while (!ingress.IsClosed()) {
                ingress.Drain(phase, windows);
                const auto now = steady_clock::now();
                if (now >= deadline) break;
                const auto remaining = duration_cast<microseconds>(deadline - now);
                const auto step = std::min(poll_interval, std::max(microseconds{1}, remaining));
                std::unique_lock lock(state_mu);
                state_changed.wait_for(lock, step, [&] { return ingress.IsClosed(); });
            }
            return ingress.IsClosed();
        };
        for (;;) {
            const auto delay =
                std::max(milliseconds::zero(), ceil<milliseconds>(due - steady_clock::now()));
            const bool stopping =
                timing.rotation_wait ? timing.rotation_wait(delay, wait_for_stop)
                                     : wait_for_stop(delay);
            const auto observed = timing.now_ms();
            if (stopping && observed < boundary) return {};

            // Elapsed time wakes the timer even when the wall clock moves back.
            // Sample the next UTC boundary before snapshotting the old window.
            // If the steady timer fired slightly before wall time crossed `boundary`,
            // advance past `boundary` to avoid scheduling an immediate micro-window.
            auto next = NextMinuteMs(observed);
            if (next == boundary) next = boundary + kMinuteMs;
            const auto wait_ms = std::min(next - observed, kMinuteMs + kMaxEarlySlewMs);
            due = steady_clock::now() + milliseconds(wait_ms);
            if (observed - boundary >= kMinuteMs) {
                ingress.Drain(phase, windows);
                windows.Discard();
                if (phase != ObservationIngress::Phase::warming) {
                    phase = ObservationIngress::Phase::recovering;
                }
            } else {
                ingress.Drain(phase, windows);
                const bool was_recording = (phase == ObservationIngress::Phase::recording);
                phase = ObservationIngress::Phase::recording;
                auto status =
                    EnqueueWindow(*sender, ingress.Rotate(boundary, windows, was_recording));
                if (!status.ok()) return status;
            }
            if (stopping) return {};
            boundary = next;
        }
    }

    void Start(WorkerTiming timing) {
        const auto now = timing.now_ms();
        const auto boundary = NextMinuteMs(now);
        const auto due = steady_clock::now() + milliseconds(boundary - now);
        sender_thread = std::thread([this] {
            try {
                if (worker_thread_init) worker_thread_init(WorkerRole::kSender);
                sender_status = sender->Run();
            } catch (const std::exception& e) {
                sender_status = {StatusCode::kInternal, e.what()};
            }
            if (!sender_status.ok()) Stop();
            {
                std::lock_guard lock(state_mu);
                sender_done = true;
            }
            state_changed.notify_all();
        });
        try {
            rotation_thread = std::thread([this, timing = std::move(timing), boundary, due] {
                try {
                    if (worker_thread_init) worker_thread_init(WorkerRole::kCollector);
                    rotation_status = Rotate(timing, boundary, due);
                } catch (const std::exception& e) {
                    rotation_status = {StatusCode::kInternal, e.what()};
                }
                Stop();
                ingress.Drain(phase, windows);
                phase = ObservationIngress::Phase::stopped;
                windows.Discard();
                sender->CloseQueue();
            });
        } catch (...) {
            sender->CloseQueue();
            sender_thread.join();
            throw;
        }
    }

    Status Close(milliseconds timeout) {
        std::lock_guard one_closer(close_mu);
        if (!rotation_thread.joinable()) return close_status;
        const auto deadline = DeadlineAfter(std::max(timeout, milliseconds::zero()));
        Stop();
        {
            std::unique_lock lock(state_mu);
            if (timeout.count() < 0) {
                state_changed.wait(lock, [&] { return sender_done; });
            } else if (!state_changed.wait_until(lock, deadline, [&] { return sender_done; })) {
                lock.unlock();
                close_status = {StatusCode::kTimeout, "reporter close timed out"};
                sender->Abort();
            }
        }
        rotation_thread.join();
        sender_thread.join();
        // Counters retain the unsent totals; release queued rows and the transport at Close.
        sender.reset();
        close_status.Append(rotation_status);
        close_status.Append(sender_status);
        const auto unsent = stats.pending_batches.load();
        if (unsent) {
            close_status.Append({StatusCode::kIoError, std::to_string(unsent) +
                                                           (unsent == 1 ? " unsent batch"
                                                                        : " unsent batches")});
        }
        return close_status;
    }
};

Status ReporterFactory::Create(Config config, std::unique_ptr<BatchWriter> writer,
                               WorkerTiming timing, std::unique_ptr<Reporter>* out) {
    if (!out) return {StatusCode::kInvalidArgument, "reporter output pointer is required"};
    auto status = NormalizeConfig(config);
    if (!status.ok()) return status;
    if (!writer) {
        auto metadata = ReadRuntimeMetadata(::gethostname);
        writer = std::make_unique<CurlHttpWriter>(config, std::move(metadata.host),
                                                  std::move(metadata.env));
    }
    auto impl = std::make_unique<Reporter::Impl>(config, std::move(writer),
                                                 std::move(timing.retry_delay));
    auto reporter = std::unique_ptr<Reporter>(new Reporter(std::move(impl)));
    reporter->impl_->Start(std::move(timing));
    *out = std::move(reporter);
    return {};
}

Status Reporter::Create(const Config& config, std::unique_ptr<Reporter>* out) {
    try {
        return ReporterFactory::Create(config, nullptr, {NowMs, {}, {}}, out);
    } catch (const std::exception& e) {
        return {StatusCode::kInternal, e.what()};
    }
}

Reporter::Reporter(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}
Reporter::~Reporter() { Close(); }

Status Reporter::RegisterSeries(std::string_view metric_name, const Tags& tags, SeriesHandle* out) {
    try {
        return impl_->ingress.RegisterSeries(metric_name, tags, out);
    } catch (const std::exception& e) {
        return {StatusCode::kInternal, e.what()};
    }
}

Status Reporter::CreateThreadRecorder(std::unique_ptr<ThreadRecorder>* out) {
    if (!out) return {StatusCode::kInvalidArgument, "thread recorder output pointer is required"};
    try {
        std::shared_ptr<SpscRing> ring;
        auto status = impl_->ingress.AttachRing(&ring);
        if (!status.ok()) return status;
        *out = std::unique_ptr<ThreadRecorder>(new ThreadRecorder(std::move(ring)));
        return {};
    } catch (const std::exception& e) {
        return {StatusCode::kInternal, e.what()};
    }
}

void Reporter::Report(int64_t interval_us, std::string_view metric_name, const Tags& tags) {
    try {
        impl_->ingress.Push(interval_us, metric_name, tags);
    } catch (const std::bad_alloc&) {
        impl_->stats.dropped_observations.fetch_add(1, std::memory_order_relaxed);
    }
}

ReporterStats Reporter::Stats() const {
    auto snapshot = impl_->stats.Snapshot();
    impl_->ingress.SnapshotIngressStats(snapshot);
    return snapshot;
}

Status Reporter::Close(milliseconds timeout) { return impl_->Close(timeout); }

}  // namespace report_api
