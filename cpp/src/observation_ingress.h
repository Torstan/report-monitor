#pragma once

#include "report_api/status.h"
#include "window_manager.h"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace report_api::detail {

struct alignas(16) Sample {
    uint32_t series_id;
    uint32_t reserved;
    int64_t value;
};
static_assert(sizeof(Sample) == 16, "Sample must remain 16 bytes");

// Single-producer, single-consumer bounded lock-free ring buffer.
// Producer hot path executes zero locks, zero heap allocations, zero syscalls and zero atomic RMWs.
// ProducerState and ConsumerState are separated by 256 bytes to prevent adjacent-line hardware
// prefetch false sharing on both Apple Silicon (2x128B) and x86-64 (2x64B).
class SpscRing {
public:
    SpscRing(size_t capacity, std::shared_ptr<const std::atomic<bool>> closed);
    ~SpscRing();

    SpscRing(const SpscRing&) = delete;
    SpscRing& operator=(const SpscRing&) = delete;

    // Cold-path page pinning (mlock) for ultra-low-latency trading workloads.
    Status LockMemory();

    // Wait-free producer hot path: all hot metadata lives in a single L1 cache line.
    bool TryPush(uint32_t series_id, int64_t value) noexcept {
        if (__builtin_expect(prod_.closed->load(std::memory_order_relaxed), 0)) return false;
        if (__builtin_expect(series_id == SeriesHandle::kInvalidId, 0)) return false;
        if (__builtin_expect(value < 0, 0)) {
            const uint64_t prev = prod_.local_invalid.load(std::memory_order_relaxed);
            prod_.local_invalid.store(prev + 1, std::memory_order_relaxed);
            return false;
        }
        const uint64_t w = prod_.write_idx.load(std::memory_order_relaxed);
        if (__builtin_expect(w - prod_.cached_read_idx == prod_.capacity, 0)) {
            prod_.cached_read_idx = cons_.read_idx.load(std::memory_order_acquire);
            if (__builtin_expect(w - prod_.cached_read_idx == prod_.capacity, 0)) {
                const uint64_t prev = prod_.local_dropped_full.load(std::memory_order_relaxed);
                prod_.local_dropped_full.store(prev + 1, std::memory_order_relaxed);
                return false;
            }
        }
        prod_.slots[w & prod_.mask] = Sample{series_id, 0, value};
        prod_.write_idx.store(w + 1, std::memory_order_release);
        return true;
    }

    // Single-consumer batch drain up to the current write_idx snapshot.
    template <typename Fn>
    size_t Drain(Fn&& fn) {
        const uint64_t r = cons_.read_idx.load(std::memory_order_relaxed);
        const uint64_t w = prod_.write_idx.load(std::memory_order_acquire);
        const size_t avail = static_cast<size_t>(w - r);
        if (avail == 0) return 0;
        const Sample* slots = slots_.data();
        const size_t mask = mask_;
        for (size_t i = 0; i < avail; ++i) {
            fn(slots[(r + i) & mask]);
        }
        cons_.read_idx.store(r + avail, std::memory_order_release);
        return avail;
    }

    void Retire() noexcept { prod_.retired.store(true, std::memory_order_release); }
    bool Retired() const noexcept { return prod_.retired.load(std::memory_order_acquire); }
    bool Empty() const noexcept {
        return cons_.read_idx.load(std::memory_order_relaxed) ==
               prod_.write_idx.load(std::memory_order_acquire);
    }
    bool IsClosed() const noexcept { return closed_owner_->load(std::memory_order_acquire); }

    uint64_t DroppedFull() const noexcept {
        return prod_.local_dropped_full.load(std::memory_order_relaxed);
    }
    uint64_t Invalid() const noexcept {
        return prod_.local_invalid.load(std::memory_order_relaxed);
    }
    size_t Capacity() const noexcept { return capacity_; }

private:
    static constexpr size_t kCacheLine = 256;

    struct alignas(kCacheLine) ProducerState {
        std::atomic<uint64_t> write_idx{0};
        uint64_t cached_read_idx{0};
        size_t capacity{0};
        size_t mask{0};
        Sample* slots{nullptr};
        const std::atomic<bool>* closed{nullptr};
        std::atomic<uint64_t> local_dropped_full{0};
        std::atomic<uint64_t> local_invalid{0};
        std::atomic<bool> retired{false};
    };

    struct alignas(kCacheLine) ConsumerState {
        std::atomic<uint64_t> read_idx{0};
    };

    ProducerState prod_;
    ConsumerState cons_;
    const size_t capacity_;
    const size_t mask_;
    bool memory_locked_ = false;
    std::shared_ptr<const std::atomic<bool>> closed_owner_;
    std::vector<Sample> slots_;
};

// Unified lock-free SPSC ingress and series registry shared by ThreadRecorder::Record
// and the legacy Reporter::Report API.
class ObservationIngress {
public:
    enum class Phase { warming, recording, recovering, stopped };

    ObservationIngress(size_t max_active_series, size_t ring_capacity, StatsCounters& stats,
                       bool lock_ring_memory = false);
    ~ObservationIngress();

    ObservationIngress(const ObservationIngress&) = delete;
    ObservationIngress& operator=(const ObservationIngress&) = delete;

    // Cold-path registration for pre-registered SeriesHandle callers.
    Status RegisterSeries(std::string_view metric_name, const Tags& tags, SeriesHandle* out);

    // Cold-path per-thread ring attachment (allocates & pre-faults on calling thread).
    Status AttachRing(std::shared_ptr<SpscRing>* out);

    // Legacy Report() entry point: reuses per-thread SPSC ring via a thread-local key cache.
    bool Push(int64_t value, std::string_view metric_name, const Tags& tags);

    void MarkClosed() noexcept { closed_->store(true, std::memory_order_release); }
    bool IsClosed() const noexcept { return closed_->load(std::memory_order_acquire); }

    // Collector-only methods (single consumer thread).
    void Drain(Phase phase, WindowManager& windows);
    std::vector<MetricRow> Rotate(int64_t boundary_ms_utc, WindowManager& windows);

    // Cold-path stats overlay (aggregates per-ring local drop/invalid counters).
    void SnapshotIngressStats(ReporterStats& out) const;

private:
    uint32_t ResolveOrRegisterDynamic(std::string_view metric_name, const Tags& tags);
    void SyncPendingRings();
    void SyncCollectorKeys();

    const uint64_t instance_id_;
    const size_t max_active_series_;
    const size_t registry_capacity_;
    const size_t ring_capacity_;
    const bool lock_ring_memory_;
    std::shared_ptr<std::atomic<bool>> closed_;
    StatsCounters& stats_;

    // Cold-path series registry (protected by registry_mu_).
    std::mutex registry_mu_;
    std::vector<SeriesKey> keys_;
    std::vector<uint8_t> pinned_;
    size_t pinned_count_ = 0;
    std::unordered_map<SeriesKey, uint32_t, SeriesKeyHash> key_to_id_;
    std::atomic<size_t> key_count_{0};

    // Collector-only mirror of keys_ (zero locks in steady state).
    std::vector<SeriesKey> collector_keys_;

    // Ring ownership list (protected by rings_mu_ on attach, retirement cleanup and Stats()).
    mutable std::mutex rings_mu_;
    std::vector<std::shared_ptr<SpscRing>> all_rings_;
    std::vector<std::shared_ptr<SpscRing>> pending_rings_;
    std::atomic<bool> has_pending_rings_{false};
    uint64_t retired_dropped_full_ = 0;
    uint64_t retired_invalid_ = 0;

    // Collector-only active ring list (zero locks in steady state).
    std::vector<std::shared_ptr<SpscRing>> collector_rings_;
};

}  // namespace report_api::detail
