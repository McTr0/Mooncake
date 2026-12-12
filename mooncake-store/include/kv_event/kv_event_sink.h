#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string_view>

#include "kv_event/kv_event_config.h"
#include "kv_event/kv_event_publisher.h"
#include "metadata/namespace_observer.h"
#include "tenant_id.h"
#include "types.h"

namespace mooncake {

struct ObjectMetadata;

// Layer 0 observability sink for KV cache events. Owns the optional ZMQ
// publisher, tenant clear epochs, and clear counters, while observing
// namespace write-release and teardown transitions under Tier 4 key guards.
class KvEventSink final : public metadata::NamespaceObserver {
   public:
    static constexpr size_t kTenantEpochSlots = 1024;

    class EpochSnapshot {
       public:
        EpochSnapshot() = default;
        explicit EpochSnapshot(
            const std::array<uint64_t, kTenantEpochSlots>& epochs) noexcept
            : epochs_(epochs) {}

        uint64_t For(const TenantId& tenant_id) const noexcept {
            return epochs_[TenantEpochSlot(tenant_id.value())];
        }

       private:
        std::array<uint64_t, kTenantEpochSlots> epochs_{};
    };

    explicit KvEventSink(KvEventConfig config = {});
    ~KvEventSink() override;

    KvEventSink(const KvEventSink&) = delete;
    KvEventSink& operator=(const KvEventSink&) = delete;
    KvEventSink(KvEventSink&&) = delete;
    KvEventSink& operator=(KvEventSink&&) = delete;

    // The owner serializes Start and Stop, starts before admitting producers
    // and quiesces them before Stop. GetStats may run concurrently.
    ErrorCode Start();
    void Stop();

    bool enabled() const noexcept {
        return active_publisher_.load(std::memory_order_acquire) != nullptr;
    }

    KvEventPublisher::Stats GetStats() const;

    // Restore and overwrite helpers keeping ObjectState's KV masks private to
    // KvEventSink.
    static void SeedRestoredObject(const ObjectMetadata& metadata,
                                   route::ObjectState& state);
    static void ClearRestoredObject(route::ObjectState& state) noexcept;
    static void InvalidateContent(route::ObjectState& state) noexcept;

    void OnBeforeTearDown(const TenantId& tenant_id,
                          const route::WriteGuard& guard) override;
    void OnWriteRelease(const TenantId& tenant_id,
                        const route::WriteGuard& guard) override;

    std::optional<uint64_t> ReadEpoch(const TenantId& tenant_id) const;
    std::optional<EpochSnapshot> SnapshotEpochs() const;
    void PublishClearedIfEpochUnchanged(const TenantId& tenant_id,
                                        uint64_t expected_epoch);

    void SetEpochTrackingForTesting(bool enabled);
    uint64_t cleared_published_count() const noexcept {
        return cleared_published_.load(std::memory_order_relaxed);
    }
    uint64_t cleared_suppressed_count() const noexcept {
        return cleared_suppressed_by_epoch_.load(std::memory_order_relaxed);
    }

   private:
    struct KvMediaMasks {
        // COMPLETE replicas whose handles are still valid (eligible to be
        // announced as `stored`).
        uint8_t live{0};
        // COMPLETE and pending REMOVED replicas still resident in `metadata`.
        // Keep already-announced tiers until cleanup or durable finalization
        // erases their records; REMOVED replicas cannot announce new tiers.
        uint8_t retained{0};
    };

    static KvMediaMasks ComputeMediaMasks(const ObjectMetadata& metadata);

    static size_t TenantEpochSlot(std::string_view tenant) noexcept {
        return std::hash<std::string_view>{}(tenant) % kTenantEpochSlots;
    }

    void BumpTenantEpoch(std::string_view tenant) noexcept;

    KvEventConfig config_;
    // Protects publisher_, final_stats_, and test_epoch_tracking_.
    mutable std::mutex lifecycle_mutex_;
    std::unique_ptr<KvEventPublisher> publisher_;
    // Producers borrow publisher_ only for the duration of a key operation.
    std::atomic<KvEventPublisher*> active_publisher_{nullptr};
    KvEventPublisher::Stats final_stats_{};
    std::atomic<bool> track_tenant_epochs_{false};
    bool test_epoch_tracking_{false};

    std::array<std::atomic<uint64_t>, kTenantEpochSlots> tenant_epochs_{};
    std::atomic<uint64_t> cleared_published_{0};
    std::atomic<uint64_t> cleared_suppressed_by_epoch_{0};
};

}  // namespace mooncake
