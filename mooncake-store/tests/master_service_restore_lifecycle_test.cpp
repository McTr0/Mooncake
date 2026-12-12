// Restore lifecycle state machine tests (RFC #4700, slice 1).
//
// The machine under test:
//   Constructed -> Recovering -> Ready -> Serving
//   (non-HA: Constructed -> Ready via MarkReadyForServing)
//   Recovering -> Failed on a failed restore.
//
// Startup commits worker admission after the last restore. Serving activation
// requires a ready, started candidate and a stop request closes it permanently.

#include "master_service.h"
#include "master_service/master_service_test_peer.h"
#include "rpc_service.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "master_service_test_fixture.h"
#include "types.h"

#ifdef __linux__
#include <cerrno>
#include <dlfcn.h>
#include <pthread.h>

namespace {
// Like kvcs_object_storage_adapter_test, inject the failure at the real
// pthread boundary. Arm only the thread executing Start(), after any ZMQ
// setup, so unrelated threads and the publisher can start normally.
struct LaunchProbe {
    const mooncake::MasterService& service;
    bool wait_for_publisher;
    unsigned fail_after;
    std::function<int()> on_partial_start;
    unsigned created{0};
    unsigned joined{0};
};
thread_local LaunchProbe* launch_probe = nullptr;

mooncake::ErrorCode StartWithProbe(mooncake::MasterService& service,
                                   LaunchProbe& probe) {
    struct Reset {
        ~Reset() { launch_probe = nullptr; }
    } reset;
    launch_probe = &probe;
    return service.Start();
}
}  // namespace

extern "C" int pthread_create(pthread_t* thread, const pthread_attr_t* attr,
                              void* (*start)(void*), void* arg) noexcept {
    static const auto create = reinterpret_cast<decltype(&pthread_create)>(
        dlsym(RTLD_NEXT, "pthread_create"));
    auto* probe = launch_probe;
    if (!probe ||
        (probe->wait_for_publisher && !probe->service.KvEventsEnabled())) {
        return create(thread, attr, start, arg);
    }
    if (probe->created == probe->fail_after) {
        const int error = probe->on_partial_start();
        if (error != 0) return error;
    }
    const int result = create(thread, attr, start, arg);
    if (result == 0) ++probe->created;
    return result;
}

extern "C" int pthread_join(pthread_t thread, void** result) {
    static const auto join = reinterpret_cast<decltype(&pthread_join)>(
        dlsym(RTLD_NEXT, "pthread_join"));
    const int status = join(thread, result);
    if (launch_probe && status == 0) ++launch_probe->joined;
    return status;
}
#endif

namespace mooncake::test {

using RestoreLifecycleState = MasterService::RestoreLifecycleState;

namespace {

StandbyObjectEntry MakeStandbyEntry(const std::string& key, uint64_t obj_size,
                                    uintptr_t addr,
                                    const std::string& endpoint) {
    StandbyObjectEntry entry;
    entry.tenant_id = TenantId::Default().value();
    entry.key = key;
    entry.metadata.client_id = generate_uuid();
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

StandbySegmentInfo MakeStandbySegment(const std::string& name,
                                      const std::string& endpoint,
                                      uint64_t capacity) {
    StandbySegmentInfo seg;
    seg.segment_name = name;
    seg.transport_endpoint = endpoint;
    seg.capacity = capacity;
    seg.is_memory_segment = true;
    return seg;
}

}  // namespace

TEST_F(MasterServiceTest, RestoreLifecycleFreshServiceStartsConstructed) {
    MasterService service(MakeStrictTenantConfig({"default"}));
    MasterServiceTestPeer peer(service);
    EXPECT_EQ(RestoreLifecycleState::kConstructed,
              service.GetRestoreLifecycleState());
    EXPECT_FALSE(service.IsStarted());
    ASSERT_EQ(ErrorCode::OK, service.Start());
    EXPECT_TRUE(peer.AdmitsBusinessWorkersForTesting());
}

TEST_F(MasterServiceTest, RestoreLifecycleSuccessfulRestoreReachesReady) {
    MasterService service(MakeStrictTenantConfig({"default"}));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(service, "ep1");
    const auto seg = MakeStandbySegment("seg", "ep1", 4096);
    auto entry = MakeStandbyEntry("restored_key", 128, 0x1000, "ep1");

    auto result = service.RestoreFromStandbySnapshot(
        {entry}, /*initial_oplog_sequence_id=*/0, {seg});
    ASSERT_TRUE(result.has_value());

    // Ready means the restore window is over, and workers remain paused
    // until Start() resolves KV publishing and launches them.
    EXPECT_EQ(RestoreLifecycleState::kReady,
              service.GetRestoreLifecycleState());
    EXPECT_FALSE(service.IsStarted());
    EXPECT_TRUE(
        service.ExistKey("restored_key", TenantId::Default()).value_or(false));

    ASSERT_EQ(ErrorCode::OK, service.Start());
    EXPECT_TRUE(service.IsStarted());

    // Restore must be refused once workers have started.
    auto late = service.RestoreFromStandbySnapshot(
        {entry}, /*initial_oplog_sequence_id=*/0, {seg});
    ASSERT_FALSE(late.has_value());
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, late.error());
}

TEST_F(MasterServiceTest, RestoreLifecycleRestoreAfterServingIsRefused) {
    MasterService service(MakeStrictTenantConfig({"default"}));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(service, "ep1");
    const auto seg = MakeStandbySegment("seg", "ep1", 4096);
    auto entry = MakeStandbyEntry("restored_key", 128, 0x1000, "ep1");

    ASSERT_TRUE(service
                    .RestoreFromStandbySnapshot(
                        {entry}, /*initial_oplog_sequence_id=*/0, {seg})
                    .has_value());
    ASSERT_EQ(ErrorCode::OK, service.Start());
    service.ActivateServing();
    ASSERT_EQ(RestoreLifecycleState::kServing,
              service.GetRestoreLifecycleState());

    auto late = service.RestoreFromStandbySnapshot(
        {entry}, /*initial_oplog_sequence_id=*/0, {seg});
    ASSERT_FALSE(late.has_value());
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, late.error());
    EXPECT_EQ(RestoreLifecycleState::kServing,
              service.GetRestoreLifecycleState());
}

TEST_F(MasterServiceTest, RestoreLifecycleRetryAfterFailedRestoreReachesReady) {
    MasterService service(MakeStrictTenantConfig({"default"}));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(service, "ep1");

    // A memory segment with no name fails validation inside the restore.
    StandbySegmentInfo invalid_seg;
    invalid_seg.is_memory_segment = true;
    ASSERT_FALSE(service
                     .RestoreFromStandbySnapshot(
                         {}, /*initial_oplog_sequence_id=*/0, {invalid_seg})
                     .has_value());
    EXPECT_EQ(RestoreLifecycleState::kFailed,
              service.GetRestoreLifecycleState());

    // Replacement restore semantics are unchanged: a retry from Failed is
    // allowed (the HA discard-repair retry tests rely on this) and a
    // successful retry reaches Ready.
    const auto seg = MakeStandbySegment("seg", "ep1", 4096);
    auto entry = MakeStandbyEntry("restored_key", 128, 0x1000, "ep1");
    ASSERT_TRUE(service
                    .RestoreFromStandbySnapshot(
                        {entry}, /*initial_oplog_sequence_id=*/0, {seg})
                    .has_value());
    EXPECT_EQ(RestoreLifecycleState::kReady,
              service.GetRestoreLifecycleState());
}

TEST_F(MasterServiceTest, RestoreLifecycleFailedRestoreReachesFailed) {
    MasterService service(MakeStrictTenantConfig({"default"}));
    // A memory segment with no name fails validation inside the restore.
    StandbySegmentInfo invalid_seg;
    invalid_seg.is_memory_segment = true;

    auto result = service.RestoreFromStandbySnapshot(
        {}, /*initial_oplog_sequence_id=*/0, {invalid_seg});
    ASSERT_FALSE(result.has_value());

    // Only a successful restore retry may make this candidate startable.
    EXPECT_EQ(RestoreLifecycleState::kFailed,
              service.GetRestoreLifecycleState());
    EXPECT_FALSE(
        MasterServiceTestPeer(service).AdmitsBusinessWorkersForTesting());
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, service.Start());
}

TEST_F(MasterServiceTest, RestoreLifecycleActivateServingRequiresReady) {
    MasterService service(MakeStrictTenantConfig({"default"}));

    // Activating a Constructed (never-restored) service must not open the
    // lifecycle: only a successful restore (Ready) may reach Serving.
    service.ActivateServing();
    EXPECT_EQ(RestoreLifecycleState::kConstructed,
              service.GetRestoreLifecycleState());

    service.MarkReadyForServing();
    service.ActivateServing();
    EXPECT_EQ(RestoreLifecycleState::kReady,
              service.GetRestoreLifecycleState());
    ASSERT_EQ(ErrorCode::OK, service.Start());
    service.ActivateServing();
    EXPECT_EQ(RestoreLifecycleState::kServing,
              service.GetRestoreLifecycleState());
}

TEST_F(MasterServiceTest, RestoreLifecycleMarkReadyRequiresConstructed) {
    MasterService service(MakeStrictTenantConfig({"default"}));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(service, "ep1");
    const auto seg = MakeStandbySegment("seg", "ep1", 4096);
    auto entry = MakeStandbyEntry("restored_key", 128, 0x1000, "ep1");
    ASSERT_TRUE(service
                    .RestoreFromStandbySnapshot(
                        {entry}, /*initial_oplog_sequence_id=*/0, {seg})
                    .has_value());

    // MarkReadyForServing is the non-HA initialization edge only; calling
    // it after a restore must not undo the Ready state or re-open anything.
    service.MarkReadyForServing();
    EXPECT_EQ(RestoreLifecycleState::kReady,
              service.GetRestoreLifecycleState());
}

TEST_F(MasterServiceTest, RestoreLifecycleWorkersPausedOnlyInRestoreWindows) {
    auto config = MakeStrictTenantConfig({"default"});
    config.client_active_ttl_sec = 1;
    MasterService service(config);
    MasterServiceTestPeer peer(service);
    auto& sessions = MasterServiceTestPeer::ClientSessions(service);
    EXPECT_FALSE(service.IsStarted());
    ASSERT_EQ(ErrorCode::OK, service.Start());
    // Drive expiry synchronously.
    sessions.Stop();

    struct Case {
        RestoreLifecycleState state;
        bool admitted;
    };
    const std::vector<Case> cases = {
        {RestoreLifecycleState::kConstructed, true},
        {RestoreLifecycleState::kRecovering, false},
        {RestoreLifecycleState::kReady, true},
        {RestoreLifecycleState::kServing, true},
        {RestoreLifecycleState::kFailed, false},
    };

    for (const auto& test_case : cases) {
        MasterServiceTestPeer::SetRestoreLifecycleStateForTesting(
            service, test_case.state);
        EXPECT_EQ(test_case.state, service.GetRestoreLifecycleState());
        EXPECT_EQ(test_case.admitted, peer.AdmitsBusinessWorkersForTesting())
            << "state=" << static_cast<int>(test_case.state);

        const UUID client_id = generate_uuid();
        const auto observed_at = ClientSessionRegistry::Clock::now();
        {
            auto registration =
                sessions.BeginRegistration(client_id, observed_at);
            ASSERT_TRUE(registration);
            registration->Commit();
        }
        ClientSessionRegistryTestPeer::ExpireSessions(
            sessions, observed_at + std::chrono::seconds(2));
        const auto session =
            ClientSessionRegistryTestPeer::Find(sessions, client_id);
        ASSERT_TRUE(session);
        EXPECT_EQ(test_case.admitted ? ClientLivenessState::SUSPECTED
                                     : ClientLivenessState::ACTIVE,
                  session->state())
            << "state=" << static_cast<int>(test_case.state);
    }
}

TEST_F(MasterServiceTest, RestoreLifecycleOverlappingRestoreIsRefused) {
    MasterService service(MakeStrictTenantConfig({"default"}));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(service, "ep1");
    const auto seg = MakeStandbySegment("seg", "ep1", 4096);
    auto entry = MakeStandbyEntry("restored_key", 128, 0x1000, "ep1");

    // Hold the restore core's exclusive lock, so the first restore cannot
    // finish once it has published Recovering. Admission is a compare_exchange
    // that runs before the core takes this lock, so the wrapper still reaches
    // Recovering deterministically -- the test does not depend on how long a
    // restore takes or on the scheduler running the second caller in time.
    auto& state_mutex = MasterServiceTestPeer::MasterStateMutex(service);
    std::unique_lock<std::shared_mutex> core_hold(state_mutex);

    tl::expected<void, ErrorCode> first_result;
    std::thread first([&] {
        first_result = service.RestoreFromStandbySnapshot({entry}, 0, {seg});
    });

    bool saw_recovering = false;
    const auto recovering_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (std::chrono::steady_clock::now() < recovering_deadline) {
        if (service.GetRestoreLifecycleState() ==
            RestoreLifecycleState::kRecovering) {
            saw_recovering = true;
            break;
        }
        std::this_thread::yield();
    }

    // Start() must also be refused while a restore is in flight.
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, service.Start());

    // The overlapping call must be refused at admission. It runs on its own
    // thread with a bounded wait: if admission ever regressed into blocking on
    // the core lock this test holds, the suite would hang instead of failing.
    tl::expected<void, ErrorCode> second_result;
    std::atomic<bool> second_done{false};
    std::thread second([&] {
        second_result = service.RestoreFromStandbySnapshot({entry}, 0, {seg});
        second_done.store(true);
    });
    const auto second_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!second_done.load(std::memory_order_acquire) &&
           std::chrono::steady_clock::now() < second_deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    const bool second_returned = second_done.load(std::memory_order_acquire);

    // Release the core and join before any fatal assertion: a fatal check
    // would otherwise return from the test with a joinable std::thread and
    // call std::terminate instead of reporting an ordinary failure.
    core_hold.unlock();
    first.join();
    second.join();

    ASSERT_TRUE(saw_recovering);
    ASSERT_TRUE(second_returned)
        << "the overlapping restore blocked on the core lock instead of being "
           "refused at admission";
    ASSERT_FALSE(second_result.has_value());
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, second_result.error());
    ASSERT_TRUE(first_result.has_value());
    EXPECT_EQ(RestoreLifecycleState::kReady,
              service.GetRestoreLifecycleState());
    EXPECT_FALSE(service.IsStarted());
    ASSERT_EQ(ErrorCode::OK, service.Start());
    EXPECT_TRUE(
        MasterServiceTestPeer(service).AdmitsBusinessWorkersForTesting());
}

#ifdef __linux__
TEST_F(MasterServiceTest,
       StartWorkerFailureRollsBackResourcesAndBlocksServing) {
    MasterServiceConfig config = MakeStrictTenantConfig({"default"});
#if defined(MOONCAKE_ENABLE_KV_EVENTS) && MOONCAKE_ENABLE_KV_EVENTS
    config.enable_kv_events = true;
    config.kv_events_bind_endpoint = "tcp://127.0.0.1:*";
    config.kv_events_backend_id = "rollback-worker-fail";
#endif
    MasterService service(config);
    service.MarkReadyForServing();
    bool injected = false;
    LaunchProbe probe{service, config.enable_kv_events, /*fail_after=*/2, [&] {
                          injected = true;
                          return EAGAIN;
                      }};
    EXPECT_EQ(ErrorCode::INTERNAL_ERROR, StartWithProbe(service, probe));
    EXPECT_TRUE(injected);
    EXPECT_GT(probe.created, 0u);
    EXPECT_GE(probe.joined, probe.created);
    EXPECT_FALSE(service.IsStarted());
    EXPECT_FALSE(service.KvEventsEnabled());
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, service.Start());
    service.ActivateServing();
    EXPECT_EQ(RestoreLifecycleState::kReady,
              service.GetRestoreLifecycleState());
}
#endif

TEST_F(MasterServiceTest, RequestStopBlocksRestartRestoreAndServing) {
    MasterService service(MakeStrictTenantConfig({"default"}));
    service.MarkReadyForServing();
    ASSERT_EQ(ErrorCode::OK, service.Start());
    ASSERT_TRUE(service.IsStarted());

    service.RequestStop();
    EXPECT_FALSE(service.IsStarted());

    // Re-starting after RequestStop() must be refused rather than re-entering
    // ClientSessionRegistry::Start() or overwriting joinable worker threads.
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, service.Start());
    EXPECT_FALSE(service.IsStarted());

    service.ActivateServing();
    EXPECT_EQ(RestoreLifecycleState::kReady,
              service.GetRestoreLifecycleState());

    const auto restore = service.RestoreFromStandbySnapshot({}, 0, {});
    ASSERT_FALSE(restore.has_value());
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, restore.error());

    service.Stop();
    service.Stop();
    EXPECT_FALSE(service.IsStarted());
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, service.Start());
}

TEST_F(MasterServiceTest,
       RequestStopBeforeStartRefusesStartAndStopRemainsSafe) {
    MasterService service(MakeStrictTenantConfig({"default"}));
    service.MarkReadyForServing();

    service.RequestStop();
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, service.Start());
    EXPECT_FALSE(service.IsStarted());

    service.ActivateServing();
    EXPECT_EQ(RestoreLifecycleState::kReady,
              service.GetRestoreLifecycleState());

    service.Stop();
    service.Stop();
}

#ifdef __linux__
TEST_F(MasterServiceTest, RequestStopConcurrentWithStartRollsBackWorkers) {
    using namespace std::chrono_literals;
    MasterService service(MakeStrictTenantConfig({"default"}));
    service.MarkReadyForServing();

    std::promise<void> launching, resume;
    auto reached = launching.get_future();
    auto release = resume.get_future();
    LaunchProbe probe{
        service, false, /*fail_after=*/2, [&] {
            launching.set_value();
            return release.wait_for(10s) == std::future_status::ready ? 0
                                                                      : EAGAIN;
        }};
    auto starting = std::async(std::launch::async,
                               [&] { return StartWithProbe(service, probe); });
    const auto status = reached.wait_for(5s);
    if (status == std::future_status::ready) service.RequestStop();
    resume.set_value();
    EXPECT_EQ(std::future_status::ready, status);
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, starting.get());
    EXPECT_GE(probe.joined, probe.created);
    EXPECT_FALSE(service.IsStarted());
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, service.Start());
    service.ActivateServing();
    EXPECT_EQ(RestoreLifecycleState::kReady,
              service.GetRestoreLifecycleState());
}
#endif

}  // namespace mooncake::test
