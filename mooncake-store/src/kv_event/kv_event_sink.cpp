#include "kv_event/kv_event_sink.h"

#include <exception>
#include <utility>

#include <glog/logging.h>

#include "object_metadata.h"
#include "replica.h"

namespace mooncake {

KvEventSink::KvEventSink(KvEventConfig config) : config_(std::move(config)) {}

KvEventSink::~KvEventSink() { Stop(); }

ErrorCode KvEventSink::Start() {
#if !defined(MOONCAKE_ENABLE_KV_EVENTS) || !MOONCAKE_ENABLE_KV_EVENTS
    return ErrorCode::OK;
#else
    if (!config_.enabled) {
        return ErrorCode::OK;
    }
    if (enabled()) {
        return ErrorCode::OK;
    }
    if (config_.bind_endpoint.empty()) {
        LOG(ERROR) << "kv_events enabled but bind_endpoint is empty";
        return ErrorCode::INVALID_PARAMS;
    }
    if (config_.backend_id.empty()) {
        LOG(ERROR) << "kv_events enabled but backend_id is empty";
        return ErrorCode::INVALID_PARAMS;
    }

    std::unique_ptr<KvEventPublisher> publisher;
    try {
        publisher = std::make_unique<KvEventPublisher>(config_);
    } catch (const std::exception& e) {
        LOG(ERROR) << "kv_events: failed to start publisher: " << e.what();
        return ErrorCode::INTERNAL_ERROR;
    } catch (...) {
        LOG(ERROR) << "kv_events: failed to start publisher: unknown error";
        return ErrorCode::INTERNAL_ERROR;
    }

    if (!publisher->enabled()) {
        return ErrorCode::INTERNAL_ERROR;
    }

    std::lock_guard<std::mutex> lock(lifecycle_mutex_);
    final_stats_ = {};
    publisher_ = std::move(publisher);
    active_publisher_.store(publisher_.get(), std::memory_order_release);
    track_tenant_epochs_.store(true, std::memory_order_release);
    return ErrorCode::OK;
#endif
}

void KvEventSink::Stop() {
    std::unique_ptr<KvEventPublisher> publisher;
    {
        std::lock_guard<std::mutex> lock(lifecycle_mutex_);
        active_publisher_.store(nullptr, std::memory_order_release);
        track_tenant_epochs_.store(test_epoch_tracking_,
                                   std::memory_order_release);
        publisher = std::move(publisher_);
    }
    if (publisher) {
        publisher->Stop();
        const auto stats = publisher->GetStats();
        std::lock_guard<std::mutex> lock(lifecycle_mutex_);
        final_stats_ = stats;
    }
}

KvEventPublisher::Stats KvEventSink::GetStats() const {
    std::lock_guard<std::mutex> lock(lifecycle_mutex_);
    if (publisher_ != nullptr) {
        return publisher_->GetStats();
    }
    return final_stats_;
}

void KvEventSink::SeedRestoredObject(const ObjectMetadata& metadata,
                                     route::ObjectState& state) {
    const uint8_t live_media = ComputeMediaMasks(metadata).live;
    state.announced_kv_media = live_media;
    state.live_kv_media = live_media;
}

void KvEventSink::ClearRestoredObject(route::ObjectState& state) noexcept {
    state.announced_kv_media = 0;
    state.live_kv_media = 0;
    state.kv_content_invalidated = false;
}

void KvEventSink::InvalidateContent(route::ObjectState& state) noexcept {
    state.kv_content_invalidated = true;
}

// Every non-memory replica type, including DFS, is normalized to the "disk"
// medium so subscribers see one logical tier per storage class.
KvEventSink::KvMediaMasks KvEventSink::ComputeMediaMasks(
    const ObjectMetadata& metadata) {
    KvMediaMasks masks;
    for (const Replica& replica : metadata.GetAllReplicas()) {
        const bool complete = replica.is_completed();
        // HA removal marks replicas before the OpLog is durable. Retain their
        // announced tiers until the finalizer erases them. An explicit content
        // invalidation (in-place Upsert) overrides this retention on release.
        if (!complete && replica.status() != ReplicaStatus::REMOVED) {
            continue;
        }
        if (replica.is_memory_replica()) {
            masks.retained |= KvEventPublisher::kMediumCpu;
            if (complete && !replica.has_invalid_mem_handle()) {
                masks.live |= KvEventPublisher::kMediumCpu;
            }
        } else if (replica.is_nof_replica()) {
            masks.retained |= KvEventPublisher::kMediumDisk;
            if (complete && !replica.has_invalid_nof_handle()) {
                masks.live |= KvEventPublisher::kMediumDisk;
            }
        } else if (replica.is_local_disk_replica()) {
            masks.retained |= KvEventPublisher::kMediumDisk;
            if (complete && !replica.has_stale_local_disk_client()) {
                masks.live |= KvEventPublisher::kMediumDisk;
            }
        } else if (replica.is_disk_replica() || replica.is_dfs_replica() ||
                   replica.is_shared_kv_replica()) {
            masks.retained |= KvEventPublisher::kMediumDisk;
            if (complete) {
                masks.live |= KvEventPublisher::kMediumDisk;
            }
        }
    }
    return masks;
}

void KvEventSink::OnBeforeTearDown(const TenantId& tenant_id,
                                   const route::WriteGuard& guard) {
    route::ObjectState& state = guard.state();
    const uint8_t announced = state.announced_kv_media;
    state.announced_kv_media = 0;
    if (announced == 0) {
        return;
    }
    if (KvEventPublisher* publisher =
            active_publisher_.load(std::memory_order_acquire);
        publisher != nullptr) {
        publisher->PublishTransition(guard.key(), tenant_id.value(),
                                     guard.metadata().group_id,
                                     std::string_view{}, announced, 0);
    }
}

void KvEventSink::OnWriteRelease(const TenantId& tenant_id,
                                 const route::WriteGuard& guard) {
    if (!track_tenant_epochs_.load(std::memory_order_acquire) ||
        !guard.has_object()) {
        return;
    }
    route::ObjectState& state = guard.state();
    const ObjectMetadata& metadata = guard.metadata();
    const uint8_t old_mask = state.announced_kv_media;

    const KvMediaMasks masks = ComputeMediaMasks(metadata);
    const uint8_t removed =
        std::exchange(state.kv_content_invalidated, false)
            ? old_mask
            : static_cast<uint8_t>(old_mask & ~masks.retained);
    // A retained announcement is not proof that a tier stayed available: a
    // tenant-wide clear may have followed its pending removal. Re-announce
    // recovery even on the same tier, and order it against any racing clear.
    const uint8_t stored = static_cast<uint8_t>(
        masks.live & (~old_mask | ~state.live_kv_media | removed));
    state.live_kv_media = masks.live;
    state.announced_kv_media =
        static_cast<uint8_t>((old_mask & ~removed) | stored);

    if ((removed | stored) == 0) {
        return;
    }
    // Both a new tier and a recovered tier can contradict `cleared`; pure
    // retractions safely precede or follow it.
    if (stored != 0) {
        BumpTenantEpoch(tenant_id.value());
    }
    if (KvEventPublisher* publisher =
            active_publisher_.load(std::memory_order_acquire);
        publisher != nullptr) {
        publisher->PublishTransition(guard.key(), tenant_id.value(),
                                     metadata.group_id, metadata.session_id,
                                     removed, stored);
    }
}

void KvEventSink::BumpTenantEpoch(std::string_view tenant) noexcept {
    tenant_epochs_[TenantEpochSlot(tenant)].fetch_add(
        1, std::memory_order_acq_rel);
}

std::optional<uint64_t> KvEventSink::ReadEpoch(
    const TenantId& tenant_id) const {
    if (!track_tenant_epochs_.load(std::memory_order_acquire)) {
        return std::nullopt;
    }
    return tenant_epochs_[TenantEpochSlot(tenant_id.value())].load(
        std::memory_order_acquire);
}

std::optional<KvEventSink::EpochSnapshot> KvEventSink::SnapshotEpochs() const {
    if (!track_tenant_epochs_.load(std::memory_order_acquire)) {
        return std::nullopt;
    }
    std::array<uint64_t, kTenantEpochSlots> epochs{};
    for (size_t i = 0; i < kTenantEpochSlots; ++i) {
        epochs[i] = tenant_epochs_[i].load(std::memory_order_acquire);
    }
    return EpochSnapshot(epochs);
}

void KvEventSink::PublishClearedIfEpochUnchanged(const TenantId& tenant_id,
                                                 uint64_t expected_epoch) {
    if (!track_tenant_epochs_.load(std::memory_order_acquire)) {
        return;
    }
    const auto& epoch = tenant_epochs_[TenantEpochSlot(tenant_id.value())];
    KvEventPublisher* publisher =
        active_publisher_.load(std::memory_order_acquire);
    const bool unchanged =
        publisher != nullptr
            ? publisher->PublishClearedIfUnchanged(tenant_id.value(), epoch,
                                                   expected_epoch)
            : (epoch.load(std::memory_order_acquire) == expected_epoch);
    if (!unchanged) {
        cleared_suppressed_by_epoch_.fetch_add(1, std::memory_order_relaxed);
        return;
    }
    cleared_published_.fetch_add(1, std::memory_order_relaxed);
}

void KvEventSink::SetEpochTrackingForTesting(bool enabled) {
    std::lock_guard<std::mutex> lock(lifecycle_mutex_);
    test_epoch_tracking_ = enabled;
    track_tenant_epochs_.store(enabled || publisher_ != nullptr,
                               std::memory_order_release);
}

}  // namespace mooncake
