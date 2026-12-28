#include "observation_ingress.h"

#include <algorithm>
#include <cassert>
#include <cerrno>
#include <cstring>
#include <sys/mman.h>

namespace report_api::detail {

namespace {

std::atomic<uint64_t> g_next_ingress_id{1};

// Zero-allocation-on-hit open-addressing cache for legacy Report() calls on one thread.
class LocalKeyCache {
public:
    uint32_t Find(std::string_view metric_name, const Tags& tags, size_t hash) const noexcept {
        if (entries_.empty()) return SeriesHandle::kInvalidId;
        const size_t mask = entries_.size() - 1;
        for (size_t i = hash & mask;; i = (i + 1) & mask) {
            const auto& e = entries_[i];
            if (!e.occupied) return SeriesHandle::kInvalidId;
            if (e.hash == hash && e.key.Matches(metric_name, tags)) return e.id;
        }
    }

    void Insert(std::string_view metric_name, const Tags& tags, size_t hash, uint32_t id,
                size_t max_entries) {
        if (count_ >= max_entries) return;
        if (entries_.empty()) {
            entries_.resize(32);
        } else if ((count_ + 1) * 10 >= entries_.size() * 7) {
            Rehash(entries_.size() * 2);
        }
        const size_t mask = entries_.size() - 1;
        for (size_t i = hash & mask;; i = (i + 1) & mask) {
            auto& e = entries_[i];
            if (!e.occupied) {
                e.occupied = true;
                e.hash = hash;
                e.id = id;
                e.key = SeriesKey{std::string(metric_name), tags};
                ++count_;
                return;
            }
            if (e.hash == hash && e.key.Matches(metric_name, tags)) {
                e.id = id;
                return;
            }
        }
    }

private:
    struct Entry {
        bool occupied = false;
        size_t hash = 0;
        uint32_t id = SeriesHandle::kInvalidId;
        SeriesKey key;
    };

    void Rehash(size_t new_cap) {
        std::vector<Entry> next(new_cap);
        const size_t mask = new_cap - 1;
        for (auto& e : entries_) {
            if (!e.occupied) continue;
            for (size_t i = e.hash & mask;; i = (i + 1) & mask) {
                if (!next[i].occupied) {
                    next[i] = std::move(e);
                    break;
                }
            }
        }
        entries_ = std::move(next);
    }

    std::vector<Entry> entries_;
    size_t count_ = 0;
};

struct LegacyThreadBinding {
    uint64_t ingress_id = 0;
    std::shared_ptr<SpscRing> ring;
    LocalKeyCache cache;

    LegacyThreadBinding() = default;
    LegacyThreadBinding(uint64_t id, std::shared_ptr<SpscRing> r)
        : ingress_id(id), ring(std::move(r)) {}
    ~LegacyThreadBinding() {
        if (ring) ring->Retire();
    }
    LegacyThreadBinding(LegacyThreadBinding&& other) noexcept
        : ingress_id(other.ingress_id), ring(std::move(other.ring)), cache(std::move(other.cache)) {
        other.ingress_id = 0;
    }
    LegacyThreadBinding& operator=(LegacyThreadBinding&& other) noexcept {
        if (this != &other) {
            if (ring) ring->Retire();
            ingress_id = other.ingress_id;
            ring = std::move(other.ring);
            cache = std::move(other.cache);
            other.ingress_id = 0;
        }
        return *this;
    }
    LegacyThreadBinding(const LegacyThreadBinding&) = delete;
    LegacyThreadBinding& operator=(const LegacyThreadBinding&) = delete;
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
                                          return !b.ring || b.ring->IsClosed();
                                      }),
                       bindings.end());
    }
};

}  // namespace

SpscRing::SpscRing(size_t capacity, std::shared_ptr<const std::atomic<bool>> closed)
    : capacity_(capacity),
      mask_(capacity - 1),
      closed_owner_(std::move(closed)),
      slots_(capacity) {
    assert(capacity >= 2 && (capacity & (capacity - 1)) == 0);
    // Pre-fault pages on the producer thread during cold initialization.
    for (auto& s : slots_) {
        s = Sample{0, 0, 0};
    }
    prod_.capacity = capacity_;
    prod_.mask = mask_;
    prod_.slots = slots_.data();
    prod_.closed = closed_owner_.get();
}

SpscRing::~SpscRing() {
    if (memory_locked_) {
        (void)::munlock(slots_.data(), slots_.size() * sizeof(Sample));
    }
}

Status SpscRing::LockMemory() {
    if (memory_locked_) return {};
    if (::mlock(slots_.data(), slots_.size() * sizeof(Sample)) != 0) {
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
    keys_.reserve(std::min<size_t>(max_active_series_, 2048));
    pinned_.reserve(std::min<size_t>(max_active_series_, 2048));
    collector_keys_.reserve(std::min<size_t>(max_active_series_, 2048));
}

ObservationIngress::~ObservationIngress() {
    MarkClosed();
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
        if (!pinned_[id]) {
            if (pinned_count_ >= max_active_series_) {
                return {StatusCode::kInternal, "max_active_series limit reached"};
            }
            pinned_[id] = 1;
            ++pinned_count_;
        }
        *out = SeriesHandle{id};
        return {};
    }
    if (pinned_count_ >= max_active_series_) {
        return {StatusCode::kInternal, "max_active_series limit reached"};
    }
    const uint32_t id = static_cast<uint32_t>(keys_.size());
    keys_.push_back(key);
    pinned_.push_back(1);
    ++pinned_count_;
    key_to_id_.emplace(std::move(key), id);
    key_count_.store(keys_.size(), std::memory_order_release);
    *out = SeriesHandle{id};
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

uint32_t ObservationIngress::ResolveOrRegisterDynamic(std::string_view metric_name,
                                                      const Tags& tags) {
    SeriesKey key{std::string(metric_name), tags};
    std::lock_guard lock(registry_mu_);
    auto it = key_to_id_.find(key);
    if (it != key_to_id_.end()) return it->second;
    if (keys_.size() >= registry_capacity_) return SeriesHandle::kInvalidId;
    const uint32_t id = static_cast<uint32_t>(keys_.size());
    keys_.push_back(key);
    pinned_.push_back(0);
    key_to_id_.emplace(std::move(key), id);
    key_count_.store(keys_.size(), std::memory_order_release);
    return id;
}

bool ObservationIngress::Push(int64_t value, std::string_view metric_name, const Tags& tags) {
    if (IsClosed()) return false;
    if (value < 0) {
        stats_.invalid_intervals.fetch_add(1, std::memory_order_relaxed);
        return false;
    }

    thread_local LegacyThreadTable table;
    LegacyThreadBinding* binding = table.Find(instance_id_);
    if (!binding) {
        table.PruneClosed();
        std::shared_ptr<SpscRing> ring;
        if (!AttachRing(&ring).ok()) return false;
        table.bindings.emplace_back(instance_id_, std::move(ring));
        binding = &table.bindings.back();
    }

    const size_t hash = HashSeriesParts(metric_name, tags);
    uint32_t id = binding->cache.Find(metric_name, tags, hash);
    if (id == SeriesHandle::kInvalidId) {
        id = ResolveOrRegisterDynamic(metric_name, tags);
        if (id == SeriesHandle::kInvalidId) {
            stats_.dropped_new_series.fetch_add(1, std::memory_order_relaxed);
            return false;
        }
        binding->cache.Insert(metric_name, tags, hash, id, registry_capacity_);
    }
    return binding->ring->TryPush(id, value);
}

void ObservationIngress::SyncPendingRings() {
    if (!has_pending_rings_.load(std::memory_order_acquire)) return;
    std::lock_guard lock(rings_mu_);
    for (auto& ring : pending_rings_) {
        collector_rings_.push_back(std::move(ring));
    }
    pending_rings_.clear();
    has_pending_rings_.store(false, std::memory_order_relaxed);
}

void ObservationIngress::SyncCollectorKeys() {
    const size_t current = key_count_.load(std::memory_order_acquire);
    if (current == collector_keys_.size()) return;
    std::lock_guard lock(registry_mu_);
    while (collector_keys_.size() < keys_.size()) {
        collector_keys_.push_back(keys_[collector_keys_.size()]);
    }
}

void ObservationIngress::Drain(Phase phase, WindowManager& windows) {
    SyncPendingRings();
    SyncCollectorKeys();

    uint64_t recovering_dropped = 0;
    for (size_t i = 0; i < collector_rings_.size();) {
        auto& ring = collector_rings_[i];
        switch (phase) {
            case Phase::recording:
                ring->Drain([&](const Sample& s) {
                    if (s.series_id >= collector_keys_.size()) {
                        SyncCollectorKeys();
                    }
                    if (s.series_id < collector_keys_.size()) {
                        windows.Record(s.series_id, s.value);
                    }
                });
                break;
            case Phase::recovering:
                recovering_dropped += ring->Drain([](const Sample&) {});
                break;
            case Phase::warming:
            case Phase::stopped:
                ring->Drain([](const Sample&) {});
                break;
        }

        if (ring->Retired() && ring->Empty()) {
            // Producer has released its reference and will never write counters again.
            const uint64_t dropped = ring->DroppedFull();
            const uint64_t invalid = ring->Invalid();
            {
                std::lock_guard lock(rings_mu_);
                retired_dropped_full_ += dropped;
                retired_invalid_ += invalid;
                all_rings_.erase(std::remove(all_rings_.begin(), all_rings_.end(), ring),
                                 all_rings_.end());
            }
            collector_rings_[i] = std::move(collector_rings_.back());
            collector_rings_.pop_back();
        } else {
            ++i;
        }
    }

    if (recovering_dropped > 0) {
        stats_.dropped_partial_window_observations.fetch_add(recovering_dropped,
                                                             std::memory_order_relaxed);
    }
}

std::vector<MetricRow> ObservationIngress::Rotate(int64_t boundary_ms_utc, WindowManager& windows) {
    SyncCollectorKeys();
    return windows.Rotate(boundary_ms_utc, collector_keys_);
}

void ObservationIngress::SnapshotIngressStats(ReporterStats& out) const {
    std::lock_guard lock(rings_mu_);
    uint64_t dropped_full = retired_dropped_full_;
    uint64_t invalid = retired_invalid_;
    for (const auto& ring : all_rings_) {
        dropped_full += ring->DroppedFull();
        invalid += ring->Invalid();
    }
    out.dropped_queue_full_observations += dropped_full;
    out.invalid_intervals += invalid;
}

}  // namespace report_api::detail
