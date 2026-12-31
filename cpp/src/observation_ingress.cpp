#include "observation_ingress.h"

#include <algorithm>
#include <cassert>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <new>
#include <sys/mman.h>
#include <unistd.h>

namespace report_api::detail {

namespace {

std::atomic<uint64_t> g_next_ingress_id{1};

size_t SystemPageSize() noexcept {
    const long ps = ::sysconf(_SC_PAGESIZE);
    return ps > 0 ? static_cast<size_t>(ps) : size_t{4096};
}

// Zero-allocation-on-hit open-addressing cache for legacy Report() calls on one thread.
class LocalKeyCache {
public:
    struct Hit {
        uint32_t id = SeriesHandle::kInvalidId;
        uint32_t generation = 0;
    };

    Hit Find(std::string_view metric_name, const Tags& tags, size_t hash) const noexcept {
        if (entries_.empty()) return {};
        const size_t mask = entries_.size() - 1;
        for (size_t i = hash & mask;; i = (i + 1) & mask) {
            const auto& e = entries_[i];
            if (!e.occupied) return {};
            if (e.hash == hash && e.key.Matches(metric_name, tags)) return {e.id, e.generation};
        }
    }

    // Caller guarantees key is absent (invoked only after Find() returned kInvalidId).
    // Strong exception guarantee: throws before mutating any entry or count_.
    void InsertAbsent(std::string_view metric_name, const Tags& tags, size_t hash, uint32_t id,
                      uint32_t generation, size_t max_entries) {
        if (count_ >= max_entries) return;

        // Allocate key before modifying table capacity or slots.
        SeriesKey owned_key{std::string(metric_name), tags};
        if (entries_.empty()) {
            entries_.resize(32);
        } else if ((count_ + 1) * 10 >= entries_.size() * 7) {
            Rehash(entries_.size() * 2);
        }

        Place(entries_, Entry{true, hash, id, generation, std::move(owned_key)});
        ++count_;
    }

    void Clear() noexcept {
        for (auto& e : entries_) {
            if (e.occupied) {
                e.occupied = false;
                e.key = {};
            }
        }
        count_ = 0;
    }

private:
    struct Entry {
        bool occupied = false;
        size_t hash = 0;
        uint32_t id = SeriesHandle::kInvalidId;
        uint32_t generation = 0;
        SeriesKey key;
    };

    static void Place(std::vector<Entry>& table, Entry&& entry) noexcept {
        const size_t mask = table.size() - 1;
        for (size_t i = entry.hash & mask;; i = (i + 1) & mask) {
            if (!table[i].occupied) {
                table[i] = std::move(entry);
                return;
            }
        }
    }

    void Rehash(size_t new_cap) {
        std::vector<Entry> next(new_cap);
        for (auto& e : entries_) {
            if (e.occupied) Place(next, std::move(e));
        }
        entries_ = std::move(next);
    }

    std::vector<Entry> entries_;
    size_t count_ = 0;
};

struct RetiringRing {
    std::shared_ptr<SpscRing> ptr;

    RetiringRing() = default;
    explicit RetiringRing(std::shared_ptr<SpscRing> p) noexcept : ptr(std::move(p)) {}
    ~RetiringRing() {
        if (ptr) ptr->Retire();
    }
    RetiringRing(RetiringRing&&) noexcept = default;
    RetiringRing& operator=(RetiringRing&& other) noexcept {
        if (this != &other) {
            if (ptr) ptr->Retire();
            ptr = std::move(other.ptr);
        }
        return *this;
    }
    RetiringRing(const RetiringRing&) = delete;
    RetiringRing& operator=(const RetiringRing&) = delete;
};

struct LegacyThreadBinding {
    uint64_t ingress_id = 0;
    RetiringRing ring;
    std::shared_ptr<const std::atomic<bool>> closed_watch;
    bool attach_failed = false;
    uint64_t cache_epoch = 0;
    LocalKeyCache cache;
};

struct LegacyThreadTable {
    std::vector<LegacyThreadBinding> bindings;

    LegacyThreadBinding* Find(uint64_t ingress_id) {
        for (auto& b : bindings) {
            if (b.ingress_id == ingress_id) return &b;
        }
        return nullptr;
    }

    void PruneClosed() {
        bindings.erase(std::remove_if(bindings.begin(), bindings.end(),
                                      [](const LegacyThreadBinding& b) {
                                          return !b.closed_watch ||
                                                 b.closed_watch->load(std::memory_order_acquire);
                                      }),
                       bindings.end());
    }
};

}  // namespace

SpscRing::SpscRing(size_t capacity, std::shared_ptr<const std::atomic<bool>> closed)
    : mask_(capacity - 1), closed_owner_(std::move(closed)) {
    assert(capacity >= 2 && (capacity & (capacity - 1)) == 0);
    const size_t page_size = SystemPageSize();
    const size_t raw_bytes = capacity * sizeof(Sample);
    alloc_bytes_ = ((raw_bytes + page_size - 1) / page_size) * page_size;

    void* mem = nullptr;
    if (::posix_memalign(&mem, page_size, alloc_bytes_) != 0 || !mem) {
        throw std::bad_alloc();
    }
    slots_ = static_cast<Sample*>(mem);
    // Pre-fault all exclusively owned pages on the producer thread during cold initialization.
    std::memset(slots_, 0, alloc_bytes_);

    prod_.capacity = capacity;
    prod_.mask = mask_;
    prod_.slots = slots_;
    prod_.closed = closed_owner_.get();
}

SpscRing::~SpscRing() {
    if (slots_) {
        if (memory_locked_) {
            (void)::munlock(slots_, alloc_bytes_);
        }
        std::free(slots_);
    }
}

Status SpscRing::LockMemory() {
    if (memory_locked_) return {};
    if (::mlock(slots_, alloc_bytes_) != 0) {
        return {StatusCode::kIoError,
                std::string("mlock SPSC ring failed: ") + std::strerror(errno)};
    }
    memory_locked_ = true;
    return {};
}

ObservationIngress::ObservationIngress(size_t max_active_series, size_t ring_capacity,
                                       StatsCounters& stats, bool lock_ring_memory)
    : instance_id_(g_next_ingress_id.fetch_add(1, std::memory_order_relaxed)),
      max_active_series_(max_active_series),
      registry_capacity_(std::max<size_t>(max_active_series * 4, 1024)),
      ring_capacity_(ring_capacity),
      lock_ring_memory_(lock_ring_memory),
      closed_(std::make_shared<std::atomic<bool>>(false)),
      stats_(stats) {
    const size_t initial = std::min<size_t>(max_active_series_, 2048);
    registry_.reserve(initial);
}

ObservationIngress::~ObservationIngress() {
    Stop();
}

void ObservationIngress::Stop() noexcept {
    {
        std::lock_guard lock(stop_mu_);
        closed_->store(true, std::memory_order_release);
    }
    stop_cv_.notify_all();
}

ObservationIngress::Wake ObservationIngress::WaitStep(
    std::chrono::steady_clock::time_point deadline, std::chrono::microseconds poll_interval) {
    if (closed_->load(std::memory_order_acquire)) return Wake::stop;
    const auto now = std::chrono::steady_clock::now();
    if (now >= deadline) return Wake::deadline;
    const auto remaining =
        std::chrono::duration_cast<std::chrono::microseconds>(deadline - now);
    const auto step = std::min(poll_interval, std::max(std::chrono::microseconds{1}, remaining));
    {
        std::unique_lock lock(stop_mu_);
        if (closed_->load(std::memory_order_acquire)) return Wake::stop;
        stop_cv_.wait_for(lock, step, [&] { return closed_->load(std::memory_order_acquire); });
    }
    if (closed_->load(std::memory_order_acquire)) return Wake::stop;
    if (std::chrono::steady_clock::now() >= deadline) return Wake::deadline;
    return Wake::poll;
}

ObservationIngress::ResolvedId ObservationIngress::AllocateSlotLocked(SeriesKey&& key, bool pin) {
    uint32_t id = 0;
    uint32_t next_generation = 1;
    if (!free_ids_.empty()) {
        id = free_ids_.back();
        // Insert into map first (only throwing operation) for strong exception safety.
        key_to_id_.emplace(key, id);
        free_ids_.pop_back();
        next_generation = registry_[id].generation + 1;
        if (next_generation == 0) next_generation = 1;
    } else {
        id = static_cast<uint32_t>(registry_.size());
        registry_.emplace_back();
        try {
            key_to_id_.emplace(key, id);
        } catch (...) {
            registry_.pop_back();
            throw;
        }
    }
    auto& slot = registry_[id];
    slot.key = std::move(key);
    slot.generation = next_generation;
    slot.pinned = pin;
    slot.allocated = true;
    if (pin) ++pinned_count_;
    registry_version_.fetch_add(1, std::memory_order_release);
    return {id, slot.generation};
}

Status ObservationIngress::RegisterSeries(std::string_view metric_name, const Tags& tags,
                                          SeriesHandle* out) {
    if (!out) return {StatusCode::kInvalidArgument, "series handle output pointer is required"};
    if (metric_name.empty()) {
        return {StatusCode::kInvalidArgument, "metric_name must be nonempty"};
    }
    if (IsClosed()) return {StatusCode::kCancelled, "reporter is closed"};

    SeriesKey key{std::string(metric_name), tags};
    std::lock_guard lock(registry_mu_);
    if (IsClosed()) return {StatusCode::kCancelled, "reporter is closed"};
    auto it = key_to_id_.find(key);
    if (it != key_to_id_.end()) {
        const uint32_t id = it->second;
        if (!registry_[id].pinned) {
            if (pinned_count_ >= max_active_series_) {
                return {StatusCode::kInternal, "max_active_series limit reached"};
            }
            registry_[id].pinned = true;
            ++pinned_count_;
            registry_version_.fetch_add(1, std::memory_order_release);
        }
        *out = SeriesHandle{id};
        return {};
    }
    if (pinned_count_ >= max_active_series_) {
        return {StatusCode::kInternal, "max_active_series limit reached"};
    }
    const auto resolved = AllocateSlotLocked(std::move(key), /*pin=*/true);
    *out = SeriesHandle{resolved.id};
    return {};
}

Status ObservationIngress::AttachRing(std::shared_ptr<SpscRing>* out) {
    if (!out) return {StatusCode::kInvalidArgument, "ring output pointer is required"};
    if (IsClosed()) return {StatusCode::kCancelled, "reporter is closed"};
    // Allocate and pre-fault the ring on the calling (producer) thread before locking.
    auto ring = std::make_shared<SpscRing>(ring_capacity_, closed_);
    if (lock_ring_memory_) {
        auto status = ring->LockMemory();
        if (!status.ok()) return status;
    }
    {
        std::lock_guard lock(rings_mu_);
        if (IsClosed()) return {StatusCode::kCancelled, "reporter is closed"};
        all_rings_.push_back(ring);
        pending_rings_.push_back(ring);
        has_pending_rings_.store(true, std::memory_order_release);
    }
    *out = std::move(ring);
    return {};
}

ObservationIngress::ResolvedId ObservationIngress::ResolveOrRegisterDynamic(
    std::string_view metric_name, const Tags& tags) {
    SeriesKey key{std::string(metric_name), tags};
    std::lock_guard lock(registry_mu_);
    if (IsClosed()) return {};
    auto it = key_to_id_.find(key);
    if (it != key_to_id_.end()) {
        const uint32_t id = it->second;
        return {id, registry_[id].generation};
    }
    if (free_ids_.empty() && registry_.size() >= registry_capacity_) return {};
    return AllocateSlotLocked(std::move(key), /*pin=*/false);
}

bool ObservationIngress::Push(int64_t value, std::string_view metric_name, const Tags& tags) {
    if (closed_->load(std::memory_order_relaxed)) return false;
    if (value < 0) {
        stats_.invalid_intervals.fetch_add(1, std::memory_order_relaxed);
        return false;
    }

    thread_local LegacyThreadTable table;
    LegacyThreadBinding* binding = table.Find(instance_id_);
    if (!binding) {
        table.PruneClosed();
        std::shared_ptr<SpscRing> ring;
        const auto status = AttachRing(&ring);
        if (!status.ok()) {
            if (status.code() != StatusCode::kCancelled) {
                stats_.dropped_observations.fetch_add(1, std::memory_order_relaxed);
                table.bindings.push_back(
                    LegacyThreadBinding{instance_id_, RetiringRing{}, closed_, true, 0, {}});
            }
            return false;
        }
        // Wrap ring before push_back so bad_alloc still retires the ring via ~RetiringRing.
        LegacyThreadBinding entry{instance_id_, RetiringRing(std::move(ring)), closed_, false, 0,
                                  {}};
        table.bindings.push_back(std::move(entry));
        binding = &table.bindings.back();
    }
    if (binding->attach_failed) {
        stats_.dropped_observations.fetch_add(1, std::memory_order_relaxed);
        return false;
    }

    const uint64_t epoch = reclaim_epoch_.load(std::memory_order_relaxed);
    if (binding->cache_epoch != epoch) {
        binding->cache.Clear();
        binding->cache_epoch = epoch;
    }

    const size_t hash = HashSeriesParts(metric_name, tags);
    auto hit = binding->cache.Find(metric_name, tags, hash);
    if (hit.id == SeriesHandle::kInvalidId) {
        const auto resolved = ResolveOrRegisterDynamic(metric_name, tags);
        if (resolved.id == SeriesHandle::kInvalidId) {
            if (!IsClosed()) {
                stats_.dropped_new_series.fetch_add(1, std::memory_order_relaxed);
            }
            return false;
        }
        hit = {resolved.id, resolved.generation};
        binding->cache.InsertAbsent(metric_name, tags, hash, hit.id, hit.generation,
                                    registry_capacity_);
    }
    return binding->ring.ptr->TryPush(hit.id, value, hit.generation);
}

void ObservationIngress::TakePendingRings(std::vector<std::shared_ptr<SpscRing>>& out) {
    if (!has_pending_rings_.load(std::memory_order_acquire)) return;
    std::lock_guard lock(rings_mu_);
    out.reserve(out.size() + pending_rings_.size());
    for (auto& ring : pending_rings_) {
        out.push_back(std::move(ring));
    }
    pending_rings_.clear();
    has_pending_rings_.store(false, std::memory_order_relaxed);
}

void ObservationIngress::RetireDrainedRing(const std::shared_ptr<SpscRing>& ring) {
    // Producer has released its reference and will never write counters again.
    const uint64_t dropped = ring->DroppedFull();
    const uint64_t invalid = ring->Invalid();
    std::lock_guard lock(rings_mu_);
    retired_dropped_full_ += dropped;
    retired_invalid_ += invalid;
    all_rings_.erase(std::remove(all_rings_.begin(), all_rings_.end(), ring), all_rings_.end());
}

bool ObservationIngress::ReclaimDynamicIds(const std::vector<uint32_t>& ids) {
    bool reclaimed = false;
    std::lock_guard lock(registry_mu_);
    for (uint32_t i : ids) {
        if (i >= registry_.size()) continue;
        auto& slot = registry_[i];
        if (slot.allocated && !slot.pinned) {
            key_to_id_.erase(slot.key);
            slot.key = {};
            slot.allocated = false;
            free_ids_.push_back(i);
            reclaimed = true;
        }
    }
    if (reclaimed) {
        registry_version_.fetch_add(1, std::memory_order_release);
        reclaim_epoch_.fetch_add(1, std::memory_order_release);
    }
    return reclaimed;
}

ReporterStats ObservationIngress::SnapshotStats() const {
    auto out = stats_.SnapshotShared();
    std::lock_guard lock(rings_mu_);
    uint64_t dropped_full = retired_dropped_full_;
    uint64_t invalid = retired_invalid_;
    for (const auto& ring : all_rings_) {
        dropped_full += ring->DroppedFull();
        invalid += ring->Invalid();
    }
    out.dropped_queue_full_observations += dropped_full;
    out.invalid_intervals += invalid;
    return out;
}

}  // namespace report_api::detail
