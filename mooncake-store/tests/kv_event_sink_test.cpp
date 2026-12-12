#include "kv_event/kv_event_sink.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <vector>

#include "client_liveness.h"
#include "ha/snapshot/batch_oplog/promotion.h"
#include "ha/standby_metadata_store.h"
#include "master_service.h"
#include "metadata/namespace.h"
#include "object_metadata.h"
#include "replica.h"
#include "types.h"

#if defined(MOONCAKE_ENABLE_KV_EVENTS) && MOONCAKE_ENABLE_KV_EVENTS
#include <endian.h>
#include <msgpack.hpp>
#include <zmq.h>
#endif

namespace mooncake::test {
namespace {

constexpr size_t kDefaultSegmentBase = 0x300000000ULL;
constexpr size_t kDefaultSegmentSize = 1024ULL * 1024ULL * 16ULL;

StandbyObjectEntry MakeStandbyCpuEntry(const std::string& key,
                                       uint64_t obj_size, uintptr_t addr,
                                       const std::string& endpoint,
                                       std::string tenant_id = "default") {
    StandbyObjectEntry entry;
    entry.tenant_id = std::move(tenant_id);
    entry.key = key;
    entry.metadata.client_id = {1, 2};
    entry.metadata.size = obj_size;
    AllocatedBuffer::Descriptor buf;
    buf.size_ = obj_size;
    buf.buffer_address_ = addr;
    buf.transport_endpoint_ = endpoint;
    Replica::Descriptor desc;
    desc.id = addr;
    desc.descriptor_variant = MemoryDescriptor{buf};
    desc.status = ReplicaStatus::COMPLETE;
    entry.metadata.replicas.push_back(desc);
    return entry;
}

StandbySegmentInfo MakeStandbyMemorySegment(const std::string& name,
                                            const std::string& endpoint,
                                            uint64_t capacity) {
    StandbySegmentInfo seg;
    seg.segment_name = name;
    seg.transport_endpoint = endpoint;
    seg.capacity = capacity;
    seg.is_memory_segment = true;
    return seg;
}

void PublishDiskObject(metadata::Namespace& ns, const std::string& key,
                       UUID client_id = UUID{1, 1}) {
    auto guard = ns.objects.WriteKey(key);
    std::vector<Replica> reps;
    reps.emplace_back("/tmp/" + key, 128, ReplicaStatus::COMPLETE);
    guard.Publish(client_id, std::chrono::system_clock::now(), 128,
                  std::move(reps));
}

template <typename Pred>
bool PollUntil(Pred&& pred,
               std::chrono::milliseconds timeout = std::chrono::seconds(5)) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (pred()) {
            return true;
        }
        std::this_thread::yield();
    }
    return pred();
}

class KvEventSinkTest : public ::testing::Test {
   protected:
    void SetUp() override {
        static std::once_flag log_init_flag;
        std::call_once(log_init_flag, [] {
            google::InitGoogleLogging("KvEventSinkTest");
            FLAGS_logtostderr = true;
        });
    }

    static UUID PrepareSegment(MasterService& service,
                               const std::string& name = "ep1",
                               size_t base = kDefaultSegmentBase,
                               size_t size = kDefaultSegmentSize) {
        Segment segment;
        segment.id = generate_uuid();
        segment.name = name;
        segment.base = base;
        segment.size = size;
        segment.te_endpoint = name;
        UUID client_id = generate_uuid();
        EXPECT_TRUE(service.MountSegment(segment, client_id).has_value());
        return client_id;
    }

    static void PutCompletedCpuObject(
        MasterService& service, const UUID& client_id, const std::string& key,
        uint64_t size = 128, const TenantId& tenant = TenantId::Default()) {
        ReplicateConfig cfg;
        cfg.replica_num = 1;
        auto start = service.PutStart(client_id, key, tenant, size, cfg);
        ASSERT_TRUE(start.has_value()) << "PutStart failed for key=" << key
                                       << ": " << toString(start.error());
        ASSERT_TRUE(service.PutEnd(client_id, key, tenant, ReplicaType::MEMORY)
                        .has_value());
    }

    static MasterServiceConfig MakeKvMasterConfig(
        const std::string& endpoint, const std::string& backend_id,
        uint64_t lease_ttl_ms = 60000) {
        MasterServiceConfig config;
        config.enable_kv_events = true;
        config.kv_events_bind_endpoint = endpoint;
        config.kv_events_backend_id = backend_id;
        config.default_kv_lease_ttl = lease_ttl_ms;
        return config;
    }
};

TEST_F(KvEventSinkTest, InactiveSinkStopBeforeStartAndDisabledConfigAreSafe) {
    KvEventConfig config;
    config.enabled = false;
    KvEventSink sink(config);

    // Stop-before-start must complete cleanly.
    sink.Stop();
    EXPECT_FALSE(sink.enabled());
    EXPECT_EQ(std::nullopt, sink.ReadEpoch(TenantId::Default()));
    EXPECT_EQ(std::nullopt, sink.SnapshotEpochs());
    EXPECT_EQ(0u, sink.GetStats().published_events);

    EXPECT_EQ(ErrorCode::OK, sink.Start());
    EXPECT_FALSE(sink.enabled());
    EXPECT_EQ(std::nullopt, sink.ReadEpoch(TenantId::Default()));
    EXPECT_EQ(std::nullopt, sink.SnapshotEpochs());

    metadata::Namespace ns(TenantId::Default(), nullptr, nullptr, nullptr,
                           &sink);
    PublishDiskObject(ns, "inactive_k", UUID{1, 2});
    {
        auto guard = ns.objects.Write("inactive_k");
        ASSERT_TRUE(guard.has_value());
        guard->TearDown();
    }
    EXPECT_EQ(0u, sink.GetStats().published_events);

    sink.Stop();
    sink.Stop();
}

#if !defined(MOONCAKE_ENABLE_KV_EVENTS) || !MOONCAKE_ENABLE_KV_EVENTS

TEST_F(KvEventSinkTest, DisabledBuildStartRemainsInactiveEvenWhenConfiguredOn) {
    KvEventConfig config;
    config.enabled = true;
    config.bind_endpoint = "tcp://127.0.0.1:*";
    config.backend_id = "disabled-build";

    KvEventSink sink(config);
    EXPECT_EQ(ErrorCode::OK, sink.Start());
    EXPECT_FALSE(sink.enabled());
    EXPECT_EQ(std::nullopt, sink.ReadEpoch(TenantId::Default()));
    EXPECT_EQ(std::nullopt, sink.SnapshotEpochs());
    EXPECT_EQ(0u, sink.GetStats().published_events);
    sink.Stop();
    sink.Stop();

    MasterService service(
        MakeKvMasterConfig("tcp://127.0.0.1:*", "disabled-build-master"));
    service.MarkReadyForServing();
    ErrorCode kv_err = ErrorCode::INTERNAL_ERROR;
    EXPECT_EQ(ErrorCode::OK, service.Start(&kv_err));
    EXPECT_EQ(ErrorCode::OK, kv_err);
    EXPECT_TRUE(service.IsStarted());
    EXPECT_FALSE(service.KvEventsEnabled());
    service.ActivateServing();
    EXPECT_EQ(MasterService::RestoreLifecycleState::kServing,
              service.GetRestoreLifecycleState());

    const UUID client_id = PrepareSegment(service, "ep1");
    PutCompletedCpuObject(service, client_id, "disabled_build_ok", 128);
    EXPECT_TRUE(service.ExistKey("disabled_build_ok", TenantId::Default())
                    .value_or(false));
    EXPECT_TRUE(
        service.Remove("disabled_build_ok", TenantId::Default(), /*force=*/true)
            .has_value());
    EXPECT_EQ(0u, service.GetKvEventStats().published_events);

    service.Stop();
    service.Stop();
}

#else

struct ReceivedEvent {
    uint64_t id{0};
    std::string type;
    std::string key;
    std::string tenant;
    std::string medium;
    std::string group;
    std::string session;
};

struct ReceivedBatch {
    uint64_t sequence{0};
    std::vector<ReceivedEvent> events;
};

bool HasEvent(const std::vector<ReceivedEvent>& events, std::string_view type,
              std::string_view key = "", std::string_view medium = "") {
    return std::any_of(events.begin(), events.end(), [&](const auto& ev) {
        return ev.type == type && (key.empty() || ev.key == key) &&
               (medium.empty() || ev.medium == medium);
    });
}

void ExpectEventOrder(const std::vector<ReceivedEvent>& events,
                      std::string_view first_type, std::string_view first_key,
                      std::string_view first_medium,
                      std::string_view second_type, std::string_view second_key,
                      std::string_view second_medium = "") {
    int first_idx = -1;
    int second_idx = -1;
    for (int i = 0; i < static_cast<int>(events.size()); ++i) {
        if (first_idx < 0 && events[i].type == first_type &&
            (first_key.empty() || events[i].key == first_key) &&
            (first_medium.empty() || events[i].medium == first_medium)) {
            first_idx = i;
        }
        if (events[i].type == second_type &&
            (second_key.empty() || events[i].key == second_key) &&
            (second_medium.empty() || events[i].medium == second_medium)) {
            second_idx = i;
        }
    }
    EXPECT_GE(first_idx, 0);
    EXPECT_GT(second_idx, first_idx);
}

// Allocates a free localhost TCP endpoint via ephemeral ZMQ bind so tests can
// verify bind/unbind transitions cleanly (unlike ipc://, TCP rejects duplicate
// binds with EADDRINUSE).
std::string AllocateTcpEndpoint() {
    void* ctx = zmq_ctx_new();
    if (!ctx) return {};
    void* pub = zmq_socket(ctx, ZMQ_PUB);
    if (!pub) {
        zmq_ctx_destroy(ctx);
        return {};
    }
    const int linger = 0;
    zmq_setsockopt(pub, ZMQ_LINGER, &linger, sizeof(linger));
    std::string endpoint;
    if (zmq_bind(pub, "tcp://127.0.0.1:*") == 0) {
        std::array<char, 128> buf{};
        size_t len = buf.size();
        if (zmq_getsockopt(pub, ZMQ_LAST_ENDPOINT, buf.data(), &len) == 0) {
            endpoint.assign(buf.data());
        }
    }
    zmq_close(pub);
    zmq_ctx_destroy(ctx);
    return endpoint;
}

bool IsEndpointUnbound(const std::string& endpoint) {
    if (endpoint.empty()) return false;
    void* ctx = zmq_ctx_new();
    if (!ctx) return false;
    void* pub = zmq_socket(ctx, ZMQ_PUB);
    if (!pub) {
        zmq_ctx_destroy(ctx);
        return false;
    }
    const int linger = 0;
    zmq_setsockopt(pub, ZMQ_LINGER, &linger, sizeof(linger));
    const bool bound = (zmq_bind(pub, endpoint.c_str()) == 0);
    zmq_close(pub);
    zmq_ctx_destroy(ctx);
    return bound;
}

class BlockingZmqPub {
   public:
    ~BlockingZmqPub() {
        if (pub_) zmq_close(pub_);
        if (ctx_) zmq_ctx_destroy(ctx_);
    }

    bool Bind() {
        ctx_ = zmq_ctx_new();
        if (!ctx_) return false;
        pub_ = zmq_socket(ctx_, ZMQ_PUB);
        if (!pub_) return false;
        const int linger = 0;
        zmq_setsockopt(pub_, ZMQ_LINGER, &linger, sizeof(linger));
        if (zmq_bind(pub_, "tcp://127.0.0.1:*") != 0) {
            return false;
        }
        std::array<char, 128> buf{};
        size_t len = buf.size();
        if (zmq_getsockopt(pub_, ZMQ_LAST_ENDPOINT, buf.data(), &len) != 0) {
            return false;
        }
        endpoint_.assign(buf.data());
        return !endpoint_.empty();
    }

    const std::string& endpoint() const noexcept { return endpoint_; }

   private:
    std::string endpoint_;
    void* ctx_{nullptr};
    void* pub_{nullptr};
};

class ZmqSubClient {
   public:
    ~ZmqSubClient() { Close(); }

    bool Connect(const std::string& endpoint) {
        ctx_ = zmq_ctx_new();
        if (!ctx_) return false;
        sub_ = zmq_socket(ctx_, ZMQ_SUB);
        if (!sub_) return false;
        const int rcv_hwm = 100000;
        const int linger = 0;
        if (zmq_setsockopt(sub_, ZMQ_RCVHWM, &rcv_hwm, sizeof(rcv_hwm)) != 0 ||
            zmq_setsockopt(sub_, ZMQ_LINGER, &linger, sizeof(linger)) != 0 ||
            zmq_setsockopt(sub_, ZMQ_SUBSCRIBE, "", 0) != 0 ||
            zmq_connect(sub_, endpoint.c_str()) != 0) {
            return false;
        }
        return true;
    }

    void Close() {
        if (sub_) {
            zmq_close(sub_);
            sub_ = nullptr;
        }
        if (ctx_) {
            zmq_ctx_destroy(ctx_);
            ctx_ = nullptr;
        }
    }

    std::optional<ReceivedBatch> ReceiveBatch(int timeout_ms) {
        zmq_pollitem_t item{sub_, 0, ZMQ_POLLIN, 0};
        if (zmq_poll(&item, 1, timeout_ms) <= 0 ||
            (item.revents & ZMQ_POLLIN) == 0) {
            return std::nullopt;
        }
        std::vector<std::string> frames;
        while (true) {
            zmq_msg_t msg;
            if (zmq_msg_init(&msg) != 0) {
                return std::nullopt;
            }
            const int rc = zmq_msg_recv(&msg, sub_, 0);
            if (rc < 0) {
                zmq_msg_close(&msg);
                return std::nullopt;
            }
            const auto* data = static_cast<const char*>(zmq_msg_data(&msg));
            frames.emplace_back(data, data + zmq_msg_size(&msg));
            const int more = zmq_msg_more(&msg);
            zmq_msg_close(&msg);
            if (!more) break;
        }
        if (frames.size() != 3 || frames[1].size() != sizeof(uint64_t)) {
            return std::nullopt;
        }
        ReceivedBatch batch;
        std::memcpy(&batch.sequence, frames[1].data(), sizeof(batch.sequence));
        batch.sequence = be64toh(batch.sequence);
        auto payload = msgpack::unpack(frames[2].data(), frames[2].size());
        using Fields = std::map<std::string, msgpack::object>;
        auto envelope =
            payload.get()
                .as<std::tuple<int64_t, std::vector<Fields>, uint32_t> >();
        for (const auto& fields : std::get<1>(envelope)) {
            auto text = [&fields](const char* name) {
                const auto it = fields.find(name);
                return (it == fields.end() || it->second.is_nil())
                           ? std::string{}
                           : it->second.as<std::string>();
            };
            batch.events.push_back({
                fields.at("event_id").as<uint64_t>(),
                text("event_type"),
                text("object_key"),
                text("tenant_id"),
                text("medium"),
                text("group_id"),
                text("session_id"),
            });
        }
        return batch;
    }

    template <typename Pred>
    std::vector<ReceivedEvent> CollectUntil(
        Pred&& pred,
        std::chrono::milliseconds timeout = std::chrono::seconds(5)) {
        std::vector<ReceivedEvent> collected;
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        while (std::chrono::steady_clock::now() < deadline) {
            const auto remaining =
                std::chrono::duration_cast<std::chrono::milliseconds>(
                    deadline - std::chrono::steady_clock::now());
            const int wait_ms =
                static_cast<int>(std::min<int64_t>(remaining.count(), 50));
            if (auto batch = ReceiveBatch(std::max(1, wait_ms))) {
                for (auto& ev : batch->events) {
                    collected.push_back(std::move(ev));
                }
                if (pred(collected)) {
                    break;
                }
            }
        }
        return collected;
    }

    std::vector<ReceivedEvent> WaitForEvent(std::string_view type,
                                            std::string_view key = "",
                                            std::string_view medium = "") {
        return CollectUntil(
            [&](const auto& evs) { return HasEvent(evs, type, key, medium); });
    }

    // Synchronizes the asynchronous ZMQ SUB handshake without a fixed sleep by
    // emitting probes via `emit_probe(probe_key)` until a probe lands. Returns
    // the exact number of probes emitted when `probes_emitted` is non-null.
    bool AwaitSubscription(
        const std::function<void(const std::string&)>& emit_probe,
        uint64_t* probes_emitted = nullptr) {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        uint64_t attempt = 0;
        while (std::chrono::steady_clock::now() < deadline) {
            const std::string probe_key =
                "__kv_sink_sub_sync_" + std::to_string(attempt++);
            emit_probe(probe_key);
            if (auto batch = ReceiveBatch(25)) {
                for (const auto& ev : batch->events) {
                    if (ev.key.rfind("__kv_sink_sub_sync_", 0) == 0) {
                        while (ReceiveBatch(5).has_value()) {
                        }
                        if (probes_emitted != nullptr) {
                            *probes_emitted = attempt;
                        }
                        return true;
                    }
                }
            }
        }
        return false;
    }

   private:
    void* ctx_{nullptr};
    void* sub_{nullptr};
};

struct DirectSinkHarness {
    std::string endpoint;
    std::unique_ptr<KvEventSink> sink;
    std::unique_ptr<metadata::Namespace> ns;
    ZmqSubClient subscriber;
    uint64_t probes_emitted{0};

    void Start(const std::string& backend_id,
               uint64_t removal_batch_timeout_us = 0) {
        endpoint = AllocateTcpEndpoint();
        ASSERT_FALSE(endpoint.empty());

        KvEventConfig config;
        config.enabled = true;
        config.bind_endpoint = endpoint;
        config.backend_id = backend_id;
        config.removal_batch_timeout_us = removal_batch_timeout_us;

        sink = std::make_unique<KvEventSink>(config);
        EXPECT_TRUE(IsEndpointUnbound(endpoint));
        sink->Stop();  // Stop-before-Start is safe.

        ASSERT_EQ(ErrorCode::OK, sink->Start());
        EXPECT_TRUE(sink->enabled());
        EXPECT_FALSE(IsEndpointUnbound(endpoint));

        ns = std::make_unique<metadata::Namespace>(
            TenantId::Default(), nullptr, nullptr, nullptr, sink.get());
        ASSERT_TRUE(subscriber.Connect(endpoint));
        ASSERT_TRUE(subscriber.AwaitSubscription(
            [&](const std::string& probe_key) {
                PublishDiskObject(*ns, probe_key);
            },
            &probes_emitted));
    }
};

void VerifyFirstEventAfterRestore(MasterService& service,
                                  const std::string& endpoint,
                                  const UUID& client_id,
                                  const std::string& restored_key,
                                  const std::string& fresh_key) {
    ASSERT_EQ(ErrorCode::OK, service.Start());
    service.ActivateServing();
    ASSERT_EQ(MasterService::RestoreLifecycleState::kServing,
              service.GetRestoreLifecycleState());

    // Check published count before subscribing so a late subscription cannot
    // hide a spurious startup `stored`.
    ASSERT_EQ(0u, service.GetKvEventStats().published_events);

    ZmqSubClient subscriber;
    ASSERT_TRUE(subscriber.Connect(endpoint));
    uint64_t probes_emitted = 0;
    ASSERT_TRUE(subscriber.AwaitSubscription(
        [&](const std::string& probe_key) {
            ReplicateConfig cfg;
            cfg.replica_num = 1;
            ASSERT_TRUE(service
                            .PutStart(client_id, probe_key, TenantId::Default(),
                                      64, cfg)
                            .has_value());
            ASSERT_TRUE(service
                            .PutEnd(client_id, probe_key, TenantId::Default(),
                                    ReplicaType::MEMORY)
                            .has_value());
        },
        &probes_emitted));

    ASSERT_TRUE(
        service.Remove(restored_key, TenantId::Default(), /*force=*/true)
            .has_value());
    const auto remove_events = subscriber.WaitForEvent("removed", restored_key);
    int restored_removed = 0;
    int restored_stored = 0;
    for (const auto& ev : remove_events) {
        if (ev.key == restored_key) {
            if (ev.type == "removed") ++restored_removed;
            if (ev.type == "stored") ++restored_stored;
        }
    }
    EXPECT_EQ(1, restored_removed);
    EXPECT_EQ(0, restored_stored);

    // published_events_ increments after zmq_sendmsg; poll instead of reading
    // immediately after the subscriber receives the message.
    ASSERT_TRUE(PollUntil([&] {
        return service.GetKvEventStats().published_events >= probes_emitted + 1;
    }));
    EXPECT_EQ(probes_emitted + 1, service.GetKvEventStats().published_events);

    ReplicateConfig cfg;
    cfg.replica_num = 1;
    ASSERT_TRUE(
        service.PutStart(client_id, fresh_key, TenantId::Default(), 128, cfg)
            .has_value());
    ASSERT_TRUE(service
                    .PutEnd(client_id, fresh_key, TenantId::Default(),
                            ReplicaType::MEMORY)
                    .has_value());
    const auto stored_events =
        subscriber.WaitForEvent("stored", fresh_key, "cpu");
    EXPECT_TRUE(HasEvent(stored_events, "stored", fresh_key, "cpu"));

    // Join the publisher thread before checking final published_events.
    service.Stop();
    EXPECT_EQ(probes_emitted + 2, service.GetKvEventStats().published_events);
}

TEST_F(KvEventSinkTest,
       DirectSinkLiveSubscriptionTransitionsCoverRetentionAndTeardown) {
    DirectSinkHarness h;
    ASSERT_NO_FATAL_FAILURE(
        h.Start("sink-live-transitions", /*removal_batch_timeout_us=*/0));
    const auto now = std::chrono::system_clock::now();
    auto active_session = std::make_shared<ClientLivenessRecord>(
        UUID{10, 1}, ClientLivenessRecord::Clock::now());

    // PROCESSING and stale LOCAL_DISK replicas must emit no `stored` and leave
    // the tenant epoch unchanged.
    const auto epoch_before_nonlive = h.sink->ReadEpoch(TenantId::Default());
    ASSERT_TRUE(epoch_before_nonlive.has_value());
    {
        auto guard = h.ns->objects.WriteKey("nonlive_k");
        std::vector<Replica> reps;
        reps.emplace_back("/tmp/nonlive_proc", 128, ReplicaStatus::PROCESSING);
        reps.emplace_back(UUID{10, 2}, 128, "stale_ep", ReplicaStatus::COMPLETE,
                          nullptr);
        guard.Publish(UUID{1, 2}, now, 128, std::move(reps));
    }
    EXPECT_EQ(*epoch_before_nonlive, *h.sink->ReadEpoch(TenantId::Default()));

    PublishDiskObject(*h.ns, "sentinel_nonlive", UUID{1, 3});
    const auto nonlive_events =
        h.subscriber.WaitForEvent("stored", "sentinel_nonlive");
    EXPECT_FALSE(std::any_of(
        nonlive_events.begin(), nonlive_events.end(),
        [](const ReceivedEvent& ev) { return ev.key == "nonlive_k"; }));

    // Adding an active LOCAL_DISK replica announces `stored(disk)` and bumps
    // the tenant epoch.
    const uint64_t epoch_before_live = *h.sink->ReadEpoch(TenantId::Default());
    {
        auto guard = h.ns->objects.WriteKey("live_ld_k");
        std::vector<Replica> reps;
        reps.emplace_back(UUID{10, 1}, 128, "live_ep", ReplicaStatus::COMPLETE,
                          active_session);
        guard.Publish(UUID{1, 4}, now, 128, std::move(reps));
    }
    EXPECT_EQ(epoch_before_live + 1, *h.sink->ReadEpoch(TenantId::Default()));
    EXPECT_TRUE(
        HasEvent(h.subscriber.WaitForEvent("stored", "live_ld_k", "disk"),
                 "stored", "live_ld_k", "disk"));

    // Marking the replica REMOVED (pending HA finalization) retains the
    // announced tier: zero `removed` emitted until erasure, epoch unchanged.
    const uint64_t epoch_before_mark = *h.sink->ReadEpoch(TenantId::Default());
    {
        auto guard = h.ns->objects.Write("live_ld_k");
        ASSERT_TRUE(guard.has_value());
        guard->metadata().VisitReplicas(
            [](const Replica&) { return true; },
            [](Replica& replica) { replica.mark_removed(); });
    }
    EXPECT_EQ(epoch_before_mark, *h.sink->ReadEpoch(TenantId::Default()));

    PublishDiskObject(*h.ns, "sentinel_retained", UUID{1, 5});
    const auto retained_events =
        h.subscriber.WaitForEvent("stored", "sentinel_retained");
    EXPECT_FALSE(HasEvent(retained_events, "removed", "live_ld_k"));

    // Erasing the pending REMOVED replica emits `removed(disk)` without bumping
    // the epoch.
    const uint64_t epoch_before_erase = *h.sink->ReadEpoch(TenantId::Default());
    {
        auto guard = h.ns->objects.Write("live_ld_k");
        ASSERT_TRUE(guard.has_value());
        guard->metadata().EraseReplicas([](const Replica&) { return true; });
    }
    EXPECT_EQ(epoch_before_erase, *h.sink->ReadEpoch(TenantId::Default()));
    EXPECT_TRUE(
        HasEvent(h.subscriber.WaitForEvent("removed", "live_ld_k", "disk"),
                 "removed", "live_ld_k", "disk"));

    // TearDown retracts announced media without bumping the epoch.
    const uint64_t epoch_before_teardown =
        *h.sink->ReadEpoch(TenantId::Default());
    {
        auto guard = h.ns->objects.Write("sentinel_retained");
        ASSERT_TRUE(guard.has_value());
        guard->TearDown();
    }
    EXPECT_EQ(epoch_before_teardown, *h.sink->ReadEpoch(TenantId::Default()));
    EXPECT_TRUE(HasEvent(
        h.subscriber.WaitForEvent("removed", "sentinel_retained", "disk"),
        "removed", "sentinel_retained", "disk"));

    h.sink->Stop();
    h.sink->Stop();
}

TEST_F(KvEventSinkTest, DirectSinkStopDrainsPendingRemovalBatch) {
    DirectSinkHarness h;
    // 2s coalesce window verifies Stop() wakes and drains promptly.
    ASSERT_NO_FATAL_FAILURE(
        h.Start("sink-drain", /*removal_batch_timeout_us=*/2000000));

    PublishDiskObject(*h.ns, "pending_rm", UUID{1, 2});
    ASSERT_TRUE(HasEvent(h.subscriber.WaitForEvent("stored", "pending_rm"),
                         "stored", "pending_rm"));
    ASSERT_TRUE(PollUntil([&] {
        return h.sink->GetStats().published_events == h.probes_emitted + 1;
    }));

    {
        auto guard = h.ns->objects.Write("pending_rm");
        ASSERT_TRUE(guard.has_value());
        guard->TearDown();
    }

    const auto stop_begin = std::chrono::steady_clock::now();
    h.sink->Stop();
    EXPECT_LT(std::chrono::steady_clock::now() - stop_begin,
              std::chrono::seconds(1));
    EXPECT_FALSE(h.sink->enabled());
    EXPECT_TRUE(IsEndpointUnbound(h.endpoint));
    EXPECT_EQ(h.probes_emitted + 2, h.sink->GetStats().published_events);

    EXPECT_TRUE(HasEvent(h.subscriber.WaitForEvent("removed", "pending_rm"),
                         "removed", "pending_rm"));

    h.sink->Stop();  // Repeated Stop is idempotent.
}

TEST_F(KvEventSinkTest, DirectSinkClearOrderingBothPathsAndSameTierRecovery) {
    DirectSinkHarness h;
    ASSERT_NO_FATAL_FAILURE(
        h.Start("sink-clear-order", /*removal_batch_timeout_us=*/0));
    const auto now = std::chrono::system_clock::now();
    auto session = std::make_shared<ClientLivenessRecord>(
        UUID{42, 1}, ClientLivenessRecord::Clock::now());

    // Order 1 (stored before clear check -> cleared suppressed), exercising
    // both ReadEpoch (tenant-scoped) and SnapshotEpochs (global).
    for (const bool use_snapshot : {false, true}) {
        const auto pre_epoch = h.sink->ReadEpoch(TenantId::Default());
        const auto snapshot = h.sink->SnapshotEpochs();
        ASSERT_TRUE(pre_epoch.has_value());
        ASSERT_TRUE(snapshot.has_value());

        const std::string racer_key =
            use_snapshot ? "racer_snapshot" : "racer_read";
        PublishDiskObject(*h.ns, racer_key, UUID{1, 2});

        const uint64_t expected_epoch =
            use_snapshot ? snapshot->For(TenantId::Default()) : *pre_epoch;
        const uint64_t prev_suppressed = h.sink->cleared_suppressed_count();
        h.sink->PublishClearedIfEpochUnchanged(TenantId::Default(),
                                               expected_epoch);
        EXPECT_EQ(prev_suppressed + 1, h.sink->cleared_suppressed_count());

        const std::string sentinel =
            use_snapshot ? "sentinel_snapshot" : "sentinel_read";
        PublishDiskObject(*h.ns, sentinel, UUID{1, 3});

        const auto events = h.subscriber.WaitForEvent("stored", sentinel);
        EXPECT_TRUE(HasEvent(events, "stored", racer_key));
        EXPECT_FALSE(HasEvent(events, "cleared"));
    }

    // Order 2 (cleared before stored) -> ZMQ sees cleared then stored.
    {
        const uint64_t epoch = *h.sink->ReadEpoch(TenantId::Default());
        const uint64_t prev_published = h.sink->cleared_published_count();
        h.sink->PublishClearedIfEpochUnchanged(TenantId::Default(), epoch);
        EXPECT_EQ(prev_published + 1, h.sink->cleared_published_count());

        PublishDiskObject(*h.ns, "after_clear_direct", UUID{1, 4});
        const auto events =
            h.subscriber.WaitForEvent("stored", "after_clear_direct");
        ExpectEventOrder(events, "cleared", "", "", "stored",
                         "after_clear_direct");
    }

    // Same-tier LOCAL_DISK recovery both orders with cleared.
    {
        auto guard = h.ns->objects.WriteKey("ld_key");
        std::vector<Replica> reps;
        reps.emplace_back(UUID{42, 1}, 128, "ld_ep_1", ReplicaStatus::COMPLETE,
                          session);
        guard.Publish(UUID{1, 5}, now, 128, std::move(reps));
    }
    ASSERT_TRUE(HasEvent(h.subscriber.WaitForEvent("stored", "ld_key", "disk"),
                         "stored", "ld_key", "disk"));

    // Order A: same-tier recovery suppresses stale clear.
    {
        const uint64_t epoch_a = *h.sink->ReadEpoch(TenantId::Default());
        {
            auto guard = h.ns->objects.Write("ld_key");
            ASSERT_TRUE(guard.has_value());
            guard->metadata().VisitReplicas(
                [](const Replica&) { return true; },
                [](Replica& replica) { replica.mark_removed(); });
        }
        {
            auto guard = h.ns->objects.Write("ld_key");
            ASSERT_TRUE(guard.has_value());
            std::vector<Replica> recovered;
            recovered.emplace_back(UUID{42, 1}, 128, "ld_ep_2",
                                   ReplicaStatus::COMPLETE, session);
            guard->metadata().AddReplicas(std::move(recovered));
        }
        const uint64_t prev_suppressed = h.sink->cleared_suppressed_count();
        h.sink->PublishClearedIfEpochUnchanged(TenantId::Default(), epoch_a);
        EXPECT_EQ(prev_suppressed + 1, h.sink->cleared_suppressed_count());

        PublishDiskObject(*h.ns, "sentinel_ld", UUID{1, 6});
        const auto events = h.subscriber.WaitForEvent("stored", "sentinel_ld");
        EXPECT_TRUE(HasEvent(events, "stored", "ld_key", "disk"));
        EXPECT_FALSE(HasEvent(events, "cleared"));
    }

    // Order B: clear published before same-tier recovery -> cleared then
    // stored.
    {
        {
            auto guard = h.ns->objects.Write("ld_key");
            ASSERT_TRUE(guard.has_value());
            guard->metadata().VisitReplicas(
                [](const Replica&) { return true; },
                [](Replica& replica) { replica.mark_removed(); });
        }
        const uint64_t epoch_b = *h.sink->ReadEpoch(TenantId::Default());
        const uint64_t prev_published = h.sink->cleared_published_count();
        h.sink->PublishClearedIfEpochUnchanged(TenantId::Default(), epoch_b);
        EXPECT_EQ(prev_published + 1, h.sink->cleared_published_count());

        {
            auto guard = h.ns->objects.Write("ld_key");
            ASSERT_TRUE(guard.has_value());
            std::vector<Replica> recovered;
            recovered.emplace_back(UUID{42, 1}, 128, "ld_ep_3",
                                   ReplicaStatus::COMPLETE, session);
            guard->metadata().AddReplicas(std::move(recovered));
        }

        const auto events =
            h.subscriber.WaitForEvent("stored", "ld_key", "disk");
        ExpectEventOrder(events, "cleared", "", "", "stored", "ld_key", "disk");
    }

    h.sink->Stop();
}

TEST_F(KvEventSinkTest, PrivateRestoreAndRetryKeepEndpointUnbound) {
    const std::string endpoint = AllocateTcpEndpoint();
    ASSERT_FALSE(endpoint.empty());

    // HA enables durable repairs. An empty connection string leaves the
    // writer unavailable so a conflict forces rollback after installation.
    MasterServiceConfig config =
        MakeKvMasterConfig(endpoint, "private-restore");
    config.enable_ha = true;
    config.enable_oplog = true;
    config.cluster_id = "late-repair-rollback-cluster";
    config.ha_backend_connstring = "";

    MasterService service(config);
    EXPECT_FALSE(service.IsStarted());
    EXPECT_FALSE(service.KvEventsEnabled());
    EXPECT_EQ(0u, service.GetKvEventStats().published_events);
    EXPECT_TRUE(IsEndpointUnbound(endpoint));

    // Early invalid-segment failure leaves endpoint unbound and emits nothing.
    StandbySegmentInfo invalid_seg;
    invalid_seg.is_memory_segment = true;
    invalid_seg.capacity = 4096;
    EXPECT_FALSE(service
                     .RestoreFromStandbySnapshot(
                         {}, /*initial_oplog_sequence_id=*/0, {invalid_seg})
                     .has_value());
    EXPECT_FALSE(service.KvEventsEnabled());
    EXPECT_EQ(0u, service.GetKvEventStats().published_events);
    EXPECT_TRUE(IsEndpointUnbound(endpoint));

    // Late durable-repair failure after installing `surviving_key` must roll
    // back the installed object while keeping endpoint unbound and silent.
    [[maybe_unused]] const UUID client_id = PrepareSegment(service, "ep1");
    const auto seg =
        MakeStandbyMemorySegment("ep1", "ep1", kDefaultSegmentSize);
    auto surviving =
        MakeStandbyCpuEntry("surviving_key", 128, kDefaultSegmentBase, "ep1");
    auto overlap_a = MakeStandbyCpuEntry("overlap_a", 128,
                                         kDefaultSegmentBase + 4096, "ep1");
    auto overlap_b = MakeStandbyCpuEntry(
        "overlap_b", 128, kDefaultSegmentBase + 4096 + 64, "ep1");
    const auto repair_fail = service.RestoreFromStandbySnapshot(
        {surviving, overlap_a, overlap_b}, 0, {seg});
    ASSERT_FALSE(repair_fail.has_value());
    EXPECT_EQ(ErrorCode::INTERNAL_ERROR, repair_fail.error());
    EXPECT_FALSE(
        service.ExistKey("surviving_key", TenantId::Default()).value_or(true));
    EXPECT_FALSE(service.KvEventsEnabled());
    EXPECT_EQ(0u, service.GetKvEventStats().published_events);
    EXPECT_TRUE(IsEndpointUnbound(endpoint));

    // A clean retry succeeds, leaving the endpoint unbound until Start().
    auto valid_entry =
        MakeStandbyCpuEntry("restored_k", 128, kDefaultSegmentBase, "ep1");
    ASSERT_TRUE(service.RestoreFromStandbySnapshot({valid_entry}, 0, {seg})
                    .has_value());
    EXPECT_TRUE(
        service.ExistKey("restored_k", TenantId::Default()).value_or(false));
    EXPECT_FALSE(service.KvEventsEnabled());
    EXPECT_EQ(0u, service.GetKvEventStats().published_events);
    EXPECT_TRUE(IsEndpointUnbound(endpoint));

    ASSERT_EQ(ErrorCode::OK, service.Start());
    service.ActivateServing();
    EXPECT_EQ(MasterService::RestoreLifecycleState::kServing,
              service.GetRestoreLifecycleState());
    EXPECT_TRUE(service.IsStarted());
    EXPECT_TRUE(service.KvEventsEnabled());
    EXPECT_FALSE(IsEndpointUnbound(endpoint));
    EXPECT_EQ(0u, service.GetKvEventStats().published_events);

    // Subsequent Start() is idempotent.
    EXPECT_EQ(ErrorCode::OK, service.Start());

    service.Stop();
    EXPECT_TRUE(IsEndpointUnbound(endpoint));
}

TEST_F(KvEventSinkTest,
       FirstEventAfterSnapshotRestoreIsRemovedAndNewKeyIsStored) {
    const std::string endpoint = AllocateTcpEndpoint();
    ASSERT_FALSE(endpoint.empty());

    MasterService service(MakeKvMasterConfig(endpoint, "snap-first-event"));
    const UUID client_id = PrepareSegment(service, "ep1");
    const auto seg =
        MakeStandbyMemorySegment("ep1", "ep1", kDefaultSegmentSize);
    auto restored =
        MakeStandbyCpuEntry("restored_snap", 128, kDefaultSegmentBase, "ep1");

    ASSERT_TRUE(
        service.RestoreFromStandbySnapshot({restored}, 0, {seg}).has_value());
    VerifyFirstEventAfterRestore(service, endpoint, client_id, "restored_snap",
                                 "fresh_snap");
}

TEST_F(KvEventSinkTest,
       FirstEventAfterBatchOpLogPromotionIsRemovedAndNewKeyIsStored) {
    const std::string endpoint = AllocateTcpEndpoint();
    ASSERT_FALSE(endpoint.empty());

    MasterService service(MakeKvMasterConfig(endpoint, "promo-first-event"));
    const UUID client_id = PrepareSegment(service, "ep1");

    auto metadata = std::make_unique<StandbyMetadataStore>();
    auto restored =
        MakeStandbyCpuEntry("restored_promo", 128, kDefaultSegmentBase, "ep1");
    ASSERT_TRUE(
        metadata->PutMetadata("default", "restored_promo", restored.metadata));

    BatchOpLogPromotionHandoff handoff;
    handoff.metadata_store = std::move(metadata);
    handoff.segments = {
        MakeStandbyMemorySegment("ep1", "ep1", kDefaultSegmentSize)};
    handoff.applied_cursor = {.batch_id = 1, .last_seq = 1};
    handoff.max_replica_id = kDefaultSegmentBase;

    ASSERT_TRUE(service.RestoreFromBatchOpLogPromotion(handoff, 1).has_value());
    VerifyFirstEventAfterRestore(service, endpoint, client_id, "restored_promo",
                                 "fresh_promo");
}

TEST_F(KvEventSinkTest, WorkerAndIngressWaitForPublisherStartupBeforeEviction) {
    const std::string endpoint = AllocateTcpEndpoint();
    ASSERT_FALSE(endpoint.empty());

    MasterServiceConfig config =
        MakeKvMasterConfig(endpoint, "worker-order", /*lease_ttl_ms=*/0);
    config.eviction_high_watermark_ratio = 0.0;
    config.eviction_ratio = 1.0;

    MasterService service(config);
    const auto seg =
        MakeStandbyMemorySegment("ep1", "ep1", kDefaultSegmentSize);
    auto restored =
        MakeStandbyCpuEntry("evict_target", 4096, kDefaultSegmentBase, "ep1");

    ASSERT_TRUE(
        service.RestoreFromStandbySnapshot({restored}, 0, {seg}).has_value());

    // Restore charges a standby orphan. Import its allocation into the
    // mounted pool that the eviction worker checks for pressure.
    Segment segment;
    segment.id = generate_uuid();
    segment.name = seg.segment_name;
    segment.te_endpoint = seg.transport_endpoint;
    segment.base = kDefaultSegmentBase;
    segment.size = seg.capacity;
    ASSERT_TRUE(service.ReMountSegment({segment}, generate_uuid()).has_value());

    // The remounted replica is above the watermark but workers stay stopped
    // until Start() resolves publishing.
    EXPECT_FALSE(service.IsStarted());
    EXPECT_FALSE(service.KvEventsEnabled());
    for (int i = 0; i < 16; ++i) {
        EXPECT_TRUE(service.ProbeKey("evict_target", TenantId::Default())
                        .value_or(false));
        std::this_thread::yield();
    }
    EXPECT_EQ(0u, service.GetKvEventStats().published_events);

    ASSERT_EQ(ErrorCode::OK, service.Start());
    service.ActivateServing();
    ASSERT_EQ(MasterService::RestoreLifecycleState::kServing,
              service.GetRestoreLifecycleState());
    ASSERT_TRUE(service.IsStarted());
    ASSERT_TRUE(service.KvEventsEnabled());

    // Poll the publisher first so repeated key reads cannot contend with
    // the eviction worker's nonblocking write guard.
    ASSERT_TRUE(PollUntil([&]() {
        if (service.GetKvEventStats().published_events != 1) {
            return false;
        }
        const auto exists =
            service.ProbeKey("evict_target", TenantId::Default());
        return exists.has_value() && !exists.value();
    }));
    const auto stats = service.GetKvEventStats();
    EXPECT_EQ(1u, stats.published_events);
    EXPECT_EQ(0u, stats.dropped_events);

    service.Stop();
}

TEST_F(KvEventSinkTest, BindFailureReportsErrorAndMasterContinuesServing) {
    BlockingZmqPub blocker;
    ASSERT_TRUE(blocker.Bind());
    const std::string& endpoint = blocker.endpoint();

    KvEventConfig sink_cfg;
    sink_cfg.enabled = true;
    sink_cfg.bind_endpoint = endpoint;
    sink_cfg.backend_id = "bind-fail-sink";
    KvEventSink direct_sink(sink_cfg);
    EXPECT_NE(ErrorCode::OK, direct_sink.Start());
    EXPECT_FALSE(direct_sink.enabled());
    direct_sink.Stop();

    // Production cold-start order: Constructed -> Ready -> Start -> Serving.
    MasterService service(MakeKvMasterConfig(endpoint, "bind-fail-master"));
    service.MarkReadyForServing();
    ASSERT_EQ(MasterService::RestoreLifecycleState::kReady,
              service.GetRestoreLifecycleState());
    ErrorCode kv_err = ErrorCode::OK;
    ASSERT_EQ(ErrorCode::OK, service.Start(&kv_err));
    EXPECT_NE(ErrorCode::OK, kv_err);
    EXPECT_TRUE(service.IsStarted());
    EXPECT_FALSE(service.KvEventsEnabled());

    // Repeated Start() stays idempotent and returns OK.
    ErrorCode repeat_kv_err = ErrorCode::INTERNAL_ERROR;
    EXPECT_EQ(ErrorCode::OK, service.Start(&repeat_kv_err));
    EXPECT_EQ(ErrorCode::OK, repeat_kv_err);

    service.ActivateServing();
    ASSERT_EQ(MasterService::RestoreLifecycleState::kServing,
              service.GetRestoreLifecycleState());

    // Master must continue serving Put/Get/Remove in Serving state with KV
    // publishing disabled despite ZMQ EADDRINUSE.
    const UUID client_id = PrepareSegment(service, "ep1");
    PutCompletedCpuObject(service, client_id, "serving_ok", 256);
    EXPECT_TRUE(
        service.ExistKey("serving_ok", TenantId::Default()).value_or(false));
    EXPECT_TRUE(
        service.GetReplicaList("serving_ok", TenantId::Default()).has_value());
    EXPECT_TRUE(
        service.Remove("serving_ok", TenantId::Default(), /*force=*/true)
            .has_value());
    EXPECT_EQ(0u, service.GetKvEventStats().published_events);

    service.Stop();
}

TEST_F(KvEventSinkTest,
       MasterServiceOverwriteAndRemoveAllOverEstablishedSubscription) {
    const std::string endpoint = AllocateTcpEndpoint();
    ASSERT_FALSE(endpoint.empty());

    MasterService service(MakeKvMasterConfig(endpoint, "remove-all-public",
                                             /*lease_ttl_ms=*/60000));
    const UUID client_id = PrepareSegment(service, "ep1");
    service.MarkReadyForServing();
    ASSERT_EQ(ErrorCode::OK, service.Start());
    service.ActivateServing();
    ASSERT_EQ(MasterService::RestoreLifecycleState::kServing,
              service.GetRestoreLifecycleState());

    ZmqSubClient subscriber;
    ASSERT_TRUE(subscriber.Connect(endpoint));
    ASSERT_TRUE(subscriber.AwaitSubscription([&](const std::string& probe_key) {
        PutCompletedCpuObject(service, client_id, probe_key, 64);
    }));

    // Public Upsert overwrite on same medium emits `removed` then `stored`.
    PutCompletedCpuObject(service, client_id, "overwrite_k", 128);
    (void)subscriber.WaitForEvent("stored", "overwrite_k");
    {
        ReplicateConfig cfg;
        cfg.replica_num = 1;
        ASSERT_TRUE(service
                        .UpsertStart(client_id, "overwrite_k",
                                     TenantId::Default(), 256, cfg)
                        .has_value());
        ASSERT_TRUE(service
                        .UpsertEnd(client_id, "overwrite_k",
                                   TenantId::Default(), ReplicaType::MEMORY)
                        .has_value());
        const auto events =
            subscriber.WaitForEvent("stored", "overwrite_k", "cpu");
        ExpectEventOrder(events, "removed", "overwrite_k", "cpu", "stored",
                         "overwrite_k", "cpu");
    }

    // Empty wipe followed by sentinel produces 0 `cleared` events.
    EXPECT_GE(service.RemoveAll(/*force=*/true), 1);
    (void)subscriber.WaitForEvent("cleared");

    EXPECT_EQ(0, service.RemoveAll(/*force=*/true));
    PutCompletedCpuObject(service, client_id, "sentinel_empty", 128);
    EXPECT_FALSE(HasEvent(subscriber.WaitForEvent("stored", "sentinel_empty"),
                          "cleared"));

    // Partial wipe (actively leased key is skipped when force=false) emits 0
    // `cleared` events.
    ASSERT_TRUE(service.GetReplicaList("sentinel_empty", TenantId::Default())
                    .has_value());
    EXPECT_EQ(0, service.RemoveAll(/*force=*/false));
    PutCompletedCpuObject(service, client_id, "sentinel_partial", 128);
    EXPECT_FALSE(HasEvent(subscriber.WaitForEvent("stored", "sentinel_partial"),
                          "cleared"));

    // Clear-before-stored ordering for both global and tenant-scoped RemoveAll.
    for (const bool global : {true, false}) {
        const std::string after_key = global ? "after_global" : "after_tenant";
        if (global) {
            EXPECT_GT(service.RemoveAll(/*force=*/true), 0);
        } else {
            EXPECT_GT(service.RemoveAll(TenantId::Default(), /*force=*/true),
                      0);
        }
        PutCompletedCpuObject(service, client_id, after_key, 128);
        const auto events = subscriber.WaitForEvent("stored", after_key);
        ExpectEventOrder(events, "cleared", "", "", "stored", after_key);
    }

    service.Stop();
}

#endif  // MOONCAKE_ENABLE_KV_EVENTS

}  // namespace
}  // namespace mooncake::test

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
