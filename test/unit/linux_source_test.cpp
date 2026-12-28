#include <gtest/gtest.h>

#include "process_scope_fixture.h"

#include <linux/futex.h>
#include <algorithm>
#include <cerrno>
#include <map>

#include "agent/source/linux/cgroup.h"
#include "agent/source/linux/decoder.h"
#include "agent/source/linux/source.h"
#include "agent/source/scheduler/quota_source.h"
#include "agent/source/scheduler/state_machine.h"
#include "causality/engine.h"
#include "testutil.h"

namespace etrace::agent::linux_source {
namespace {
namespace v1 = causality::v1;

bool has(const v1::Event& e, std::string_view kind, std::string_view label = {}) {
	return std::ranges::any_of(e.resources(), [&](const auto& id) {
		return id.kind() == kind && (label.empty() || id.opaque_id() == label);
	});
}

linux_record placed(unsigned kind, uint64_t ts) {
	return {.ts = ts,
	        .start = 500000000,
	        .object = (22ULL << 32) | 23,
	        .cgroup = 33,
	        .tgid = 20,
	        .tid = 21,
	        .cpu = 4,
	        .kind = kind,
	        .flags = LS_PLACED | LS_PRIORITY | LS_DETAIL | LS_HIERARCHY,
	        .queue_cpu = 4,
	        .priority = 120,
	        .peer_priority = 100,
	        .sequence = 10,
	        .peer_start = 400000000,
	        .ancestors = {12, 2},
	        .ancestor_generations = {30, 20},
	        .cgroup_generation = 44};
}

struct LinuxSourceTest : ::testing::Test, causality::IEventSink {
	std::vector<v1::Event> events;
	bool reject = false;
	etrace::testing::ProcessScopeFixture proc;
	causality::SourceConfig config{.host_id = "host", .job_id = "job", .proc_root = proc.root.path()};
	Decoder decoder{config, *this};

	causality::Status emit(v1::Event ev) override {
		if (reject) {
			return causality::Status::BudgetExhausted("full");
		}
		events.push_back(std::move(ev));
		return causality::Status::Ok();
	}
	causality::Status flush(std::stop_token) override { return causality::Status::Ok(); }

	v1::WindowInput window() const {
		v1::WindowInput input;
		input.set_tenant("tenant");
		input.set_job_id(config.job_id);
		input.set_revision(1);
		input.set_begin_ns(1);
		input.set_end_ns(1000);
		std::map<std::string, uint64_t> sequences;
		auto calibrate = [](v1::ClockStamp* stamp) {
			stamp->set_normalized_ns(stamp->raw_ns());
			stamp->set_uncertainty_ns(0);
			stamp->set_calibration_epoch(1);
		};
		for (const auto& event : events) {
			auto& copy = *input.add_events();
			copy = event;
			copy.mutable_id()->set_sequence(++sequences[copy.id().source_instance()]);
			calibrate(copy.mutable_stamp());
			if (copy.has_wait())
				calibrate(copy.mutable_wait()->mutable_end());
			if (copy.has_execution())
				calibrate(copy.mutable_execution()->mutable_end());
			*input.mutable_target() = copy.id();
		}
		return input;
	}

	void feed(unsigned kind, uint64_t ts, uint64_t object = 0, int64_t value = 0, uint32_t tid = 21) {
		decoder.consume({.ts = ts,
		                 .start = 500000000,
		                 .object = object,
		                 .value = value,
		                 .tgid = 20,
		                 .tid = tid,
		                 .cpu = 4,
		                 .kind = kind});
	}
};

TEST_F(LinuxSourceTest, UnknownBirthDoesNotProduceAStableActorOrLifecycle) {
	feed(LS_FORK, 100, 0, 0, 42);
	ASSERT_EQ(events.size(), 1u);
	EXPECT_FALSE(events.front().has_execution_scope());
	EXPECT_TRUE(events.front().actor().partial());
	EXPECT_TRUE(events.front().lifecycle().resource().partial());
	feed(LS_IN, 120);
	EXPECT_TRUE(events.back().has_execution_scope());
	EXPECT_FALSE(events.back().actor().partial());
}

TEST_F(LinuxSourceTest, WakeSuccessSplitsBlockedAndRunnableIgnoringDuplicateAndWaking) {
	feed(LS_IN, 100);
	feed(LS_SLEEP, 150);
	feed(LS_WAKING, 180);
	feed(LS_WAKE, 200);
	feed(LS_WAKE, 220);
	feed(LS_IN, 230);
	std::string wait, runnable;
	size_t intervals = 0;
	for (const auto& ev : events) {
		EXPECT_EQ(ev.actor().opaque_id(), "20:21");
		EXPECT_EQ(ev.actor().scope(), "host");
		EXPECT_EQ(ev.actor().generation(), 500000000);
		if (ev.transition().previous() == v1::BLOCKED && ev.transition().next() == v1::RUNNABLE) {
			wait = ev.transition().wait_id();
			runnable = ev.transition().runnable_id();
			EXPECT_EQ(ev.stamp().raw_ns(), 200u);
		}
		if (ev.has_wait()) {
			EXPECT_EQ(ev.stamp().raw_ns(), 150u);
			EXPECT_EQ(ev.wait().end().raw_ns(), 200u);
			EXPECT_EQ(ev.wait().completion_relation(), v1::SCHED_WAKE);
			EXPECT_EQ(ev.wait().wait_id(), wait);
			++intervals;
		}
		if (ev.has_execution()) {
			bool queued = ev.execution().kind() == v1::CPU_RUNNABLE;
			EXPECT_EQ(ev.stamp().raw_ns(), queued ? 200u : 100u);
			EXPECT_EQ(ev.execution().end().raw_ns(), queued ? 230u : 150u);
			++intervals;
		}
		if (ev.transition().previous() == v1::RUNNABLE && ev.transition().next() == v1::RUNNING) {
			EXPECT_EQ(ev.transition().runnable_id(), runnable);
		}
	}
	EXPECT_EQ(intervals, 3u);
	EXPECT_FALSE(wait.empty());
	EXPECT_FALSE(runnable.empty());
}

TEST_F(LinuxSourceTest, LostWakeOrRingOverflowCannotProduceACompleteInterval) {
	feed(LS_SLEEP, 100);
	feed(LS_IN, 110);
	feed(LS_PREEMPT, 120);
	decoder.lost(130, 4, "ring_overflow");
	feed(LS_IN, 140);
	EXPECT_TRUE(std::ranges::any_of(events, [](auto& e) { return e.has_gap(); }));
	for (const auto& e : events) {
		EXPECT_FALSE(e.has_wait());
		EXPECT_NE(e.execution().kind(), v1::CPU_RUNNABLE);
	}
}

TEST_F(LinuxSourceTest, SinkBackpressureInvalidatesOpenIntervalsAndReportsLossOnRecovery) {
	feed(LS_IN, 100);
	reject = true;
	feed(LS_SLEEP, 120);
	reject = false;
	feed(LS_WAKE, 130);
	EXPECT_TRUE(std::ranges::any_of(events, [](auto& e) { return e.has_gap(); }));
	EXPECT_FALSE(std::ranges::any_of(events, [](auto& e) { return e.has_wait(); }));
}

TEST_F(LinuxSourceTest, FutexNeverClaimsLockOwnershipOrExportsAnAddress) {
	feed(LS_FUTEX, 100, 123456789, FUTEX_WAIT_PRIVATE);
	feed(LS_FUTEX_END, 120, 0, -ETIMEDOUT);
	ASSERT_EQ(events.size(), 1u);
	const auto& e = events.front();
	EXPECT_EQ(e.wait().outcome(), v1::TIMED_OUT);
	EXPECT_EQ(e.wait().mode(), v1::OPAQUE);
	EXPECT_NE(e.wait().completion_relation(), v1::LOCK_RELEASE);
	EXPECT_EQ(e.DebugString().find("123456789"), std::string::npos);
}

TEST_F(LinuxSourceTest, OnlySuccessfulReleaseOfInitializedMutexBindsToConcurrentAcquirer) {
	feed(LS_INIT, 10, 3456);
	feed(LS_INIT_END, 11);
	feed(LS_LOCK, 12, 3456);
	feed(LS_LOCK_END, 14);
	feed(LS_LOCK, 20, 3456, 0, 22);
	feed(LS_UNLOCK, 30, 3456);
	feed(LS_UNLOCK_END, 31);
	feed(LS_LOCK_END, 32, 0, 0, 22);
	auto release = std::ranges::find_if(
	        events, [](auto& e) { return e.synchronization().action() == v1::Synchronization::RELEASE; });
	ASSERT_NE(release, events.end());
	EXPECT_FALSE(release->synchronization().matched_operation().empty());
	EXPECT_TRUE(std::ranges::any_of(events, [&](auto& e) {
		return e.wait().completion_relation() == v1::LOCK_RELEASE &&
		       e.wait().wait_id() == release->synchronization().matched_operation() &&
		       e.wait().end().raw_ns() == 32;
	}));
	feed(LS_DESTROY, 40, 3456);
	feed(LS_DESTROY_END, 41);
	feed(LS_LOCK, 42, 3456);
	feed(LS_LOCK_END, 43);
	EXPECT_TRUE(events.back().resources(0).partial());
}

TEST_F(LinuxSourceTest, DelayedUnlockReturnRequiresSuccessBeforeMatchingTheWaiter) {
	feed(LS_INIT, 10, 12);
	feed(LS_INIT_END, 11);
	feed(LS_LOCK, 12, 12);
	feed(LS_LOCK_END, 13);
	feed(LS_LOCK, 14, 12, 0, 22);
	feed(LS_UNLOCK, 15, 12);
	feed(LS_LOCK_END, 16, 0, 0, 22);
	EXPECT_FALSE(std::ranges::any_of(events, [](auto& e) { return e.has_wait(); }));
	feed(LS_UNLOCK_END, 17);
	auto found = std::ranges::find_if(events, [](auto& e) { return e.has_wait(); });
	ASSERT_NE(found, events.end());
	EXPECT_EQ(found->actor().opaque_id(), "20:22");
	EXPECT_EQ(found->wait().end().raw_ns(), 16u);
	EXPECT_EQ(found->wait().completion_relation(), v1::LOCK_RELEASE);
}

TEST_F(LinuxSourceTest, FailedUnlockAndAddressReuseNeverBindAnOldWaiter) {
	feed(LS_INIT, 10, 12);
	feed(LS_INIT_END, 11);
	feed(LS_LOCK, 12, 12);
	feed(LS_LOCK_END, 13);
	feed(LS_LOCK, 14, 12, 0, 22);
	feed(LS_UNLOCK, 15, 12);
	feed(LS_UNLOCK_END, 16, 0, EPERM);
	feed(LS_DESTROY, 17, 12);
	feed(LS_DESTROY_END, 18);
	feed(LS_INIT, 19, 12);
	feed(LS_INIT_END, 20);
	feed(LS_LOCK, 21, 12);
	feed(LS_LOCK_END, 22);
	feed(LS_UNLOCK, 23, 12);
	feed(LS_UNLOCK_END, 24);
	feed(LS_LOCK_END, 25, 0, 0, 22);
	EXPECT_FALSE(std::ranges::any_of(events, [](auto& e) { return e.has_wait(); }));
	EXPECT_TRUE(events.back().resources(0).partial());
}

TEST_F(LinuxSourceTest, QuotaCountersAndUnverifiedCfsIntervalsDoNotImplyThreadOwnership) {
	decoder.quota({12, 10, 100, {100, 200, 3, 23}, "0-7", "0-3"});
	decoder.consume({.ts = 101, .cgroup = 12, .cpu = 3, .kind = LS_THROTTLE});
	decoder.consume({.ts = 110, .cgroup = 12, .cpu = 4, .kind = LS_UNTHROTTLE});
	decoder.consume({.ts = 120, .cgroup = 12, .cpu = 3, .kind = LS_UNTHROTTLE});
	ASSERT_EQ(events.size(), 2u);
	for (auto& e : events) {
		EXPECT_FALSE(e.has_actor());
		EXPECT_EQ(e.resources(0).kind(), "cgroup_cpu");
		EXPECT_TRUE(e.resources(0).partial());
		EXPECT_FALSE(e.execution().predecessors_complete());
	}
	EXPECT_EQ(events.back().execution().end().raw_ns(), 120u);
}

TEST_F(LinuxSourceTest, SnapshotAdapterCannotClaimThreadQuotaWithoutVerifiedRunqueue) {
	scheduler::QuotaSchedulerSource source(true, true);
	ASSERT_TRUE(source.start(config, *this).ok());
	scheduler::ThreadKey key{20, 21, 500000000};
	scheduler::CgroupQuotaSnapshot sample{12, 4, 50, true};
	ASSERT_TRUE(source.on_cgroup_throttle(key, sample, 100, 200).ok());
	EXPECT_FALSE(source.on_cgroup_throttle(key, sample, 200, 100).ok());
	source.stop();
	ASSERT_EQ(events.size(), 1u);
	const auto& e = events.front();
	EXPECT_FALSE(e.has_actor());
	EXPECT_TRUE(e.resources(0).partial());
	EXPECT_TRUE(has(e, "cgroup_cpu", "12"));
	EXPECT_EQ(e.execution().kind(), v1::RESOURCE_SERVICE);
	EXPECT_FALSE(e.execution().predecessors_complete());
}

TEST_F(LinuxSourceTest, MissingOrSpuriousSocketWakeDoesNotImplySuccessfulReceive) {
	feed(LS_TCP_WAIT, 10);
	feed(LS_TCP_WAIT_END, 20, 0, 0);
	ASSERT_EQ(events.size(), 1u);
	EXPECT_NE(events.front().wait().outcome(), v1::SATISFIED);
	EXPECT_EQ(events.front().wait().mode(), v1::OPAQUE);
}

TEST_F(LinuxSourceTest, MismatchedInterruptAndServiceNestingReportCoverageGaps) {
	feed(LS_IRQ, 10, 2);
	feed(LS_IRQ_END, 12, 3);
	decoder.lost(14, 0, {});
	feed(LS_FAULT, 20);
	feed(LS_RECLAIM_END, 22);
	decoder.lost(24, 0, {});
	ASSERT_EQ(events.size(), 2u);
	EXPECT_TRUE(events[0].gap().reason().starts_with("interrupt_mismatch"));
	EXPECT_TRUE(events[1].gap().reason().starts_with("unpaired_service"));
}

TEST_F(LinuxSourceTest, VerifiedThrottleBindsOnlyRunnableOnOriginalRunqueueWithMatchingAncestor) {
	auto wake = placed(LS_WAKE, 100);
	wake.cpu = 7;
	decoder.consume(wake);
	decoder.consume({.ts = 110,
	                 .cgroup = 12,
	                 .cpu = 4,
	                 .kind = LS_THROTTLE,
	                 .flags = LS_THROTTLED,
	                 .cgroup_generation = 30});
	decoder.consume({.ts = 140,
	                 .cgroup = 12,
	                 .cpu = 4,
	                 .kind = LS_UNTHROTTLE,
	                 .flags = LS_THROTTLED,
	                 .cgroup_generation = 30});
	decoder.consume(placed(LS_IN, 150));
	ASSERT_GE(events.size(), 3u);
	EXPECT_EQ(events.front().transition().cpu(), 4u);
	int exact = 0;
	for (const auto& e : events) {
		for (const auto& r : e.resources()) {
			if (r.kind() == "cfs_rq_throttle") {
				EXPECT_FALSE(r.partial());
				EXPECT_EQ(r.generation(), 110u);
				EXPECT_EQ(r.opaque_id(), "12:4");
				EXPECT_TRUE(has(e, "cpu", "4"));
				++exact;
			}
		}
	}
	EXPECT_EQ(exact, 2);
	EXPECT_TRUE(has(events.back(), "cgroup_cpu", "33"));
	EXPECT_TRUE(has(events.back(), "cgroup_ancestor", "12"));
	EXPECT_FALSE(events.back().execution().predecessors_complete());
}

// With per-task throttling a throttled cfs_rq stays queued, so a runnable
// task overlapping the throttle may simply be waiting for the CPU. Only a
// switch into throttle limbo binds the throttle, even when it began before
// the task switched out.
TEST_F(LinuxSourceTest, PerTaskThrottleBindsOnlyLimboSwitches) {
	for (bool limbo : {false, true}) {
		decoder.configure(limbo ? 2 : 1, 1000);
		const uint64_t base = limbo ? 1000 : 0;
		auto begin = placed(LS_PREEMPT, base + 100);
		begin.flags |= LS_TASK_THROTTLE_MODEL | (limbo ? LS_TASK_THROTTLED : 0);
		auto finish = placed(LS_IN, base + 150);
		finish.flags |= LS_TASK_THROTTLE_MODEL;
		auto throttle = linux_record{.ts = base + 90,
		                             .cgroup = 12,
		                             .cpu = 4,
		                             .kind = LS_THROTTLE,
		                             .flags = LS_THROTTLED,
		                             .cgroup_generation = 30};
		decoder.consume(throttle);
		decoder.consume(begin);
		throttle.ts = base + 140;
		throttle.kind = LS_UNTHROTTLE;
		decoder.consume(throttle);
		decoder.consume(finish);
		const auto& queued = events.back();
		ASSERT_EQ(queued.execution().kind(), v1::CPU_RUNNABLE) << limbo;
		EXPECT_TRUE(has(queued, "throttle_limbo", limbo ? "yes" : "no")) << limbo;
		EXPECT_EQ(has(queued, "cfs_rq_throttle", "12:4"), limbo) << limbo;
		EXPECT_TRUE(has(queued, "cgroup_ancestor", "12")) << limbo;
	}
}

// Without the per-task model flag the overlap rule applies unchanged.
TEST_F(LinuxSourceTest, LegacyThrottleModelReportsNoLimboState) {
	auto wake = placed(LS_WAKE, 100);
	decoder.consume(wake);
	decoder.consume(placed(LS_IN, 150));
	EXPECT_FALSE(has(events.back(), "throttle_limbo"));
}

TEST_F(LinuxSourceTest, IncompletePlacementOrMigrationCannotAttributeThrottleOrCompetition) {
	for (int mode = 0; mode < 7; ++mode) {
		decoder.configure(mode + 1, 1000);
		auto begin = placed(LS_PREEMPT, 100);
		auto finish = placed(LS_IN, 150);
		auto throttle = linux_record{.ts = 110,
		                             .cgroup = 12,
		                             .cpu = 4,
		                             .kind = LS_THROTTLE,
		                             .flags = LS_THROTTLED,
		                             .cgroup_generation = 30};
		if (mode == 0)
			begin.flags &= ~LS_PLACED;
		if (mode == 1)
			finish.ancestors[0] = 13;
		if (mode == 2)
			throttle.cpu = 5;
		if (mode == 3)
			throttle.flags = 0;
		if (mode == 4)
			finish.cgroup = 13;
		decoder.consume(begin);
		decoder.consume(throttle);
		if (mode == 5)
			decoder.consume(placed(LS_MIGRATE, 120));
		if (mode == 6)
			decoder.consume(placed(LS_CGROUP_MOVE, 120));
		throttle.ts = 140;
		throttle.kind = LS_UNTHROTTLE;
		decoder.consume(throttle);
		decoder.consume(finish);
		ASSERT_EQ(events.back().execution().kind(), v1::CPU_RUNNABLE);
		EXPECT_FALSE(has(events.back(), "cfs_rq_throttle")) << mode;
		EXPECT_FALSE(has(events.back(), "cpu_competitor")) << mode;
		EXPECT_EQ(events.back().stamp().raw_ns(), 100u);
	}
}

TEST_F(LinuxSourceTest, CompetitorRequiresAdjacentSwitchesAndStablePeerBirth) {
	for (int mode = 0; mode < 4; ++mode) {
		decoder.configure(mode + 1, 1000);
		auto begin = placed(LS_PREEMPT, 100);
		begin.flags |= LS_SWITCH_PREEMPT;
		auto finish = placed(LS_IN, 200);
		finish.sequence = mode == 1 ? 12 : 11;
		if (mode == 2)
			++finish.peer_start;
		decoder.consume(begin);
		if (mode == 3)
			decoder.consume(placed(LS_MIGRATE, 150));
		decoder.consume(finish);
		auto& e = events.back();
		EXPECT_EQ(has(e, "cpu_competitor", "22:23"), mode == 0);
		EXPECT_TRUE(has(e, "sched_priority", "120"));
		EXPECT_EQ(has(e, "competitor_priority", "100"), mode == 0);
	}
}

TEST_F(LinuxSourceTest, NestedMemoryServicesAndFaultOutcomesAreDistinctAndThreadScoped) {
	feed(LS_FAULT, 100);
	feed(LS_RECLAIM, 110);
	feed(LS_COMPACT, 120);
	feed(LS_MEMCG, 130);
	feed(LS_MEMCG_END, 140);
	feed(LS_COMPACT_END, 150);
	feed(LS_RECLAIM_END, 160);
	feed(LS_NUMA, 170);
	feed(LS_NUMA_END, 180);
	feed(LS_FAULT_END, 190, 0, 4);
	ASSERT_EQ(events.size(), 5u);
	EXPECT_TRUE(has(events[0], "memcg_reclaim"));
	EXPECT_TRUE(has(events[1], "compaction"));
	EXPECT_TRUE(has(events[2], "direct_reclaim"));
	EXPECT_TRUE(has(events[3], "numa_fault"));
	EXPECT_TRUE(has(events[4], "page_fault"));
	EXPECT_TRUE(has(events[4], "fault_result", "major"));
	EXPECT_EQ(events[4].stamp().raw_ns(), 100u);
	for (auto [flags, outcome] : {std::pair{0, "minor"}, {1028, "retry"}, {1, "error"}, {2048, "fallback"}}) {
		feed(LS_FAULT, 200 + events.size() * 10);
		feed(LS_FAULT_END, 201 + events.size() * 10, 0, flags);
		EXPECT_TRUE(has(events.back(), "fault_result", outcome));
		EXPECT_EQ(events.back().actor().opaque_id(), "20:21");
	}
}

TEST_F(LinuxSourceTest, PiRequeueAndWaitvKeepDistinctOpaqueOutcomes) {
	feed(LS_FUTEX, 10, 0, FUTEX_LOCK_PI_PRIVATE);
	feed(LS_FUTEX_END, 12, 0, -ETIMEDOUT);
	feed(LS_FUTEX, 14, 0, FUTEX_WAIT_REQUEUE_PI);
	feed(LS_FUTEX_END, 16, 0, -EINTR);
	decoder.consume(
	        {.ts = 18, .start = 500000000, .tgid = 20, .tid = 21, .kind = LS_FUTEX, .flags = LS_FUTEX_WAITV});
	feed(LS_FUTEX_END, 20, 0, 2);
	ASSERT_EQ(events.size(), 3u);
	EXPECT_TRUE(has(events[0], "futex_operation", "lock_pi"));
	EXPECT_EQ(events[0].wait().outcome(), v1::TIMED_OUT);
	EXPECT_TRUE(has(events[1], "futex_operation", "wait_requeue_pi"));
	EXPECT_EQ(events[1].wait().outcome(), v1::CANCELLED);
	EXPECT_TRUE(has(events[2], "futex_operation", "waitv"));
	EXPECT_EQ(events[2].wait().outcome(), v1::SATISFIED);
	for (const auto& e : events)
		EXPECT_EQ(e.wait().mode(), v1::OPAQUE);
}

TEST_F(LinuxSourceTest, RwLockAndSpinDispatchRequireObservedOwnersAndDoNotConfuseCondvarBroadcast) {
	for (auto kind : {LS_RW_INIT, LS_SPIN_INIT}) {
		bool spin = kind == LS_SPIN_INIT;
		auto acquire = spin ? LS_SPIN_LOCK : LS_WRITE_LOCK;
		auto release = spin ? LS_SPIN_UNLOCK : LS_RW_UNLOCK;
		decoder.configure(spin ? 2 : 1, 1000);
		events.clear();
		feed(kind, 10, 3456);
		feed(kind + 1, 11);
		feed(acquire, 12, 3456);
		feed(acquire + 1, 13);
		feed(acquire, 14, 3456, 0, 22);
		feed(release, 15, 3456);
		feed(release + 1, 16);
		feed(acquire + 1, 17, 0, 0, 22);
		ASSERT_TRUE(std::ranges::any_of(events, [&](auto& e) {
			return e.wait().completion_relation() == v1::LOCK_RELEASE &&
			       has(e, "lock_mode", spin ? "spin" : "write");
		}));
	}
	events.clear();
	feed(LS_COND_TIMED, 20, 12345);
	feed(LS_COND_BROADCAST, 25, 12345, 0, 22);
	feed(LS_COND_BROADCAST_END, 26, 0, 0, 22);
	feed(LS_COND_TIMED_END, 28, 0, ETIMEDOUT);
	ASSERT_EQ(events.size(), 2u);
	EXPECT_TRUE(has(events.front(), "condvar_broadcast"));
	EXPECT_EQ(events.back().wait().outcome(), v1::TIMED_OUT);
	EXPECT_EQ(events.back().wait().mode(), v1::OPAQUE);
}

TEST_F(LinuxSourceTest, BioCompletionAndSynchronousWaitShareOpaqueInstanceButMergeInvalidatesBinding) {
	for (bool merge : {false, true}) {
		decoder.configure(merge ? 2 : 1, 1000);
		events.clear();
		feed(LS_BIO_WAIT, 10, 456);
		if (merge)
			feed(LS_BIO_MERGE, 11, 456);
		decoder.consume({.ts = 12, .object = 999, .value = 1024, .cpu = 4, .kind = LS_ISSUE, .sequence = 456});
		feed(LS_COMPLETE, 13, 999, 1024);
		feed(LS_BIO_DONE, 14, 456);
		feed(LS_BIO_WAIT_END, 15);
		ASSERT_FALSE(events.empty());
		EXPECT_EQ(has(events.front(), "bio"), !merge);
		EXPECT_FALSE(events.front().has_actor());
		EXPECT_TRUE(has(events.back(), "bio"));
		EXPECT_EQ(events.back().wait().mode(), v1::OPAQUE);
		EXPECT_EQ(events.back().actor().opaque_id(), "20:21");
		EXPECT_EQ(has(events.back(), "bio_completed"), !merge);
	}
}

TEST_F(LinuxSourceTest, BioOverlapAfterPartialTransfersRetainsBytesAndCompletionToken) {
	feed(LS_BIO_WAIT, 20, 456);
	decoder.consume({.ts = 30, .object = 999, .value = 8192, .cpu = 4, .kind = LS_ISSUE, .sequence = 456});
	feed(LS_COMPLETE, 40, 999, 4096);
	EXPECT_TRUE(events.empty());
	feed(LS_COMPLETE, 50, 999, 4096);
	feed(LS_BIO_DONE, 50, 456);
	feed(LS_BIO_WAIT_END, 60);
	ASSERT_EQ(events.size(), 2u);
	EXPECT_TRUE(has(events[0], "block_bytes", "8192"));
	EXPECT_TRUE(has(events[1], "bio_completed"));
	auto input = window();
	const auto out = causality::solve(input);
	ASSERT_EQ(out.edges_size(), 1);
	EXPECT_EQ(out.edges(0).reason(), "verified_bio_overlap");
	EXPECT_EQ(out.edges(0).grade(), v1::OBSERVED);
	EXPECT_TRUE(out.root_candidates().empty());
	EXPECT_FALSE(out.critical_path().duration().has_upper_ns());
	auto targeted = input;
	auto& unrelated = *targeted.add_events();
	unrelated = input.events(0);
	unrelated.mutable_id()->set_source_instance("other");
	unrelated.clear_actor();
	unrelated.clear_resources();
	const auto partial = causality::solve(targeted, {.max_events = 2});
	ASSERT_EQ(partial.edges_size(), 1);
	EXPECT_TRUE(partial.truncated());
	EXPECT_EQ(partial.edges(0).SerializeAsString(), out.edges(0).SerializeAsString());
	EXPECT_FALSE(partial.critical_path().duration().has_upper_ns());
	auto external = input;
	external.set_targeted_slice(true);
	external.set_truncated(true);
	const auto unseen = causality::solve(external);
	ASSERT_EQ(unseen.edges_size(), 1);
	EXPECT_EQ(unseen.edges(0).grade(), v1::UNKNOWN_EVIDENCE);
	EXPECT_EQ(unseen.edges(0).reason(), "incomplete_bio_index");
	const auto truncated = causality::solve(input, {.max_edges = 0});
	EXPECT_TRUE(truncated.truncated());
	EXPECT_TRUE(truncated.edges().empty());
	auto* gap = input.add_events();
	*gap = input.events(0);
	gap->mutable_id()->set_sequence(2);
	gap->clear_resources();
	gap->mutable_gap()->set_affected_source("block_io");
	const auto lost = causality::solve(input);
	ASSERT_EQ(lost.edges_size(), 1);
	EXPECT_EQ(lost.edges(0).grade(), v1::UNKNOWN_EVIDENCE);
	EXPECT_EQ(lost.edges(0).reason(), "coverage_gap");
}

TEST_F(LinuxSourceTest, BioOverlapRejectsMissingDuplicateMergedAndEarlyCompletions) {
	for (unsigned mode = 0; mode < 5; ++mode) {
		SCOPED_TRACE(mode);
		decoder.configure(mode + 1, 1000);
		events.clear();
		feed(LS_BIO_WAIT, 20, 456);
		decoder.consume({.ts = 30, .object = 999, .value = 8192, .cpu = 4, .kind = LS_ISSUE, .sequence = 456});
		feed(LS_COMPLETE, 40, 999, 4096);
		feed(LS_COMPLETE, 50, 999, 4096);
		if (mode)
			feed(LS_BIO_DONE, mode == 1 ? 49 : 51, 456);
		if (mode == 2)
			feed(LS_BIO_DONE, 52, 456);
		if (mode == 3)
			feed(LS_BIO_MERGE, 52, 456);
		feed(LS_BIO_WAIT_END, 60, 0, mode == 4 ? -EIO : 0);
		const auto out = causality::solve(window());
		EXPECT_TRUE(std::ranges::none_of(out.edges(), [](const auto& e) { return e.grade() == v1::OBSERVED; }));
		EXPECT_TRUE(std::ranges::find(out.unknown_reasons(), "missing_io_wait") != out.unknown_reasons().end());
	}
}

TEST_F(LinuxSourceTest, CondvarWaitersRetainOutcomesWithoutInferringSignalOwnership) {
	feed(LS_COND_WAIT, 20, 456);
	feed(LS_COND_TIMED, 21, 456, 0, 22);
	feed(LS_COND_SIGNAL, 22, 456, 0, 23);
	feed(LS_COND_SIGNAL_END, 23, 0, 0, 23);
	feed(LS_COND_BROADCAST, 24, 456, 0, 23);
	feed(LS_COND_BROADCAST_END, 25, 0, 0, 23);
	feed(LS_COND_WAIT_END, 26);
	feed(LS_COND_TIMED_END, 27, 0, ETIMEDOUT, 22);
	ASSERT_EQ(events.size(), 4u);
	EXPECT_TRUE(has(events[0], "condvar_signal"));
	EXPECT_TRUE(has(events[1], "condvar_broadcast"));
	auto input = window();
	for (int i : {2, 3}) {
		*input.mutable_target() = input.events(i).id();
		const auto out = causality::solve(input);
		ASSERT_EQ(out.nodes_size(), 1);
		EXPECT_EQ(out.nodes(0).operation(), i == 2 ? "SATISFIED" : "TIMED_OUT");
		EXPECT_TRUE(out.edges().empty());
		EXPECT_TRUE(out.root_candidates().empty());
		EXPECT_TRUE(std::ranges::find(out.unknown_reasons(), "unverified_condvar_waker") !=
		            out.unknown_reasons().end());
	}
}

TEST_F(LinuxSourceTest, InterruptsAreNestedTerminalObservationsWithoutWakerInference) {
	feed(LS_SOFTIRQ, 10, 3);
	feed(LS_IRQ, 11, 23);
	feed(LS_IRQ_END, 13, 23);
	feed(LS_SOFTIRQ_END, 14, 3);
	ASSERT_EQ(events.size(), 2u);
	EXPECT_TRUE(has(events[0], "irq", "4:23"));
	EXPECT_TRUE(has(events[1], "softirq", "4:3"));
	for (auto& e : events) {
		EXPECT_FALSE(e.has_actor());
		EXPECT_EQ(e.execution().kind(), v1::RESOURCE_SERVICE);
		EXPECT_EQ(e.dependencies_size(), 0);
	}
}

TEST_F(LinuxSourceTest, TcpSocketWaitUsesCookieAndRttWithNoRequestLevelBinding) {
	feed(LS_TCP_WAIT, 10, 365, 250);
	decoder.consume({.ts = 13, .object = 365, .value = 310, .kind = LS_TCP_RETRANSMIT});
	feed(LS_TCP_WAIT_END, 14, 0, 1);
	ASSERT_EQ(events.size(), 2u);
	EXPECT_TRUE(has(events.front(), "tcp_retransmit"));
	EXPECT_FALSE(events.front().has_actor());
	EXPECT_TRUE(has(events.back(), "socket_cookie", "365"));
	EXPECT_TRUE(has(events.back(), "tcp_srtt_us", "250"));
	EXPECT_EQ(events.back().wait().mode(), v1::OPAQUE);
	const auto out = causality::solve(window());
	ASSERT_EQ(out.edges_size(), 1);
	EXPECT_EQ(out.edges(0).reason(), "socket_retransmit_overlap");
	EXPECT_EQ(out.edges(0).grade(), v1::OBSERVED);
	feed(LS_TCP_WAIT, 20);
	feed(LS_TCP_WAIT_END, 21, 0, -EINTR);
	EXPECT_FALSE(has(events.back(), "socket_cookie"));
	EXPECT_EQ(events.back().wait().outcome(), v1::CANCELLED);
}

TEST_F(LinuxSourceTest, CgroupIdentityChecksCurrentInodeAndRetainsOnlyVerifiedContainerHints) {
	etrace::testing::TempDir root;
	using etrace::testing::write_file;
	std::string container(64, 'a');
	std::string path =
	        "/kubepods-pod01234567_89ab_cdef_0123_456789abcdef.slice/cri-containerd-" + container + ".scope";
	write_file(root / "proc/12/cgroup", "0::" + path + "\n");
	write_file(root / ("cg" + path + "/cpu.max"), "max 100000\n");
	QuotaSampler sampler(root / "proc", root / "cg");
	auto labels = sampler.membership(12);
	ASSERT_NE(labels.id, 0u);
	decoder.membership(labels);
	auto entering = placed(LS_IN, 100);
	entering.cgroup = labels.id;
	entering.cgroup_generation = 91;
	decoder.consume(entering);
	ASSERT_FALSE(events.empty());
	EXPECT_TRUE(has(events.front(), "pod_uid", "01234567-89ab-cdef-0123-456789abcdef"));
	EXPECT_TRUE(has(events.front(), "container_id", container));
	EXPECT_TRUE(std::ranges::any_of(events.front().resources(), [](auto& r) {
		return r.kind() == "cgroup" && r.generation() == 91 && !r.partial();
	}));
	++entering.cgroup;
	entering.ts = 110;
	decoder.consume(entering);
	EXPECT_FALSE(has(events.back(), "container_id"));
	write_file(root / "proc/12/cgroup", "0::/../../escape\n");
	EXPECT_EQ(sampler.membership(12).id, 0u);
}

TEST_F(LinuxSourceTest, ReusedLeafCannotConsumeAnEarlierThrottle) {
	auto begin = placed(LS_WAKE, 100);
	auto end = placed(LS_IN, 150);
	begin.cgroup_generation = 5;
	end.cgroup_generation = 6;
	decoder.consume(begin);
	decoder.consume({.ts = 110,
	                 .cgroup = 33,
	                 .cpu = 4,
	                 .kind = LS_THROTTLE,
	                 .flags = LS_THROTTLED,
	                 .cgroup_generation = 5});
	decoder.consume({.ts = 140,
	                 .cgroup = 33,
	                 .cpu = 4,
	                 .kind = LS_UNTHROTTLE,
	                 .flags = LS_THROTTLED,
	                 .cgroup_generation = 5});
	decoder.consume(end);
	ASSERT_FALSE(events.empty());
	EXPECT_FALSE(has(events.back(), "cfs_rq_throttle"));
}

TEST_F(LinuxSourceTest, CondvarTimeoutAndOverlappingReadersInvalidateOwnership) {
	feed(LS_RW_INIT, 10, 12);
	feed(LS_RW_INIT_END, 11);
	feed(LS_READ_LOCK, 12, 12);
	feed(LS_READ_LOCK_END, 13);
	feed(LS_READ_LOCK, 14, 12, 0, 22);
	feed(LS_READ_LOCK_END, 15, 0, 0, 22);
	feed(LS_WRITE_LOCK, 16, 12, 0, 23);
	feed(LS_RW_UNLOCK, 17, 12);
	feed(LS_RW_UNLOCK_END, 18);
	feed(LS_WRITE_LOCK_END, 19, 0, 0, 23);
	EXPECT_TRUE(events.back().resources(0).partial());
	feed(LS_INIT, 20, 13);
	feed(LS_INIT_END, 21);
	feed(LS_LOCK, 22, 13);
	feed(LS_LOCK_END, 23);
	decoder.consume({.ts = 24,
	                 .start = 500000000,
	                 .object = 14,
	                 .tgid = 20,
	                 .tid = 21,
	                 .kind = LS_COND_TIMED,
	                 .sequence = 13});
	feed(LS_COND_TIMED_END, 25, 0, ETIMEDOUT);
	feed(LS_UNLOCK, 26, 13);
	feed(LS_UNLOCK_END, 27);
	EXPECT_TRUE(events.back().resources(0).partial());
	for (auto& e : events)
		EXPECT_NE(e.wait().completion_relation(), v1::LOCK_RELEASE);
}

TEST_F(LinuxSourceTest, ExitDestroysThreadAndStopsOpenCalls) {
	feed(LS_IN, 100);
	feed(LS_FUTEX, 110, 123, FUTEX_WAIT_PRIVATE);
	feed(LS_EXIT, 120);
	feed(LS_FUTEX_END, 130);
	EXPECT_TRUE(std::ranges::any_of(events, [](auto& e) {
		return e.lifecycle().action() == v1::ResourceLifecycle::DESTROY &&
		       e.lifecycle().resource().kind() == "thread";
	}));
	EXPECT_FALSE(std::ranges::any_of(events, [](auto& e) { return e.has_wait(); }));
}

TEST_F(LinuxSourceTest, PollBudgetLossIsExplicitAndAProbeChangeDropsOpenIntervals) {
	decoder.configure(1, 1);
	feed(LS_IN, 100);
	feed(LS_SLEEP, 110);
	decoder.lost(120, 0, {});
	ASSERT_TRUE(std::ranges::any_of(
	        events, [](auto& e) { return e.has_gap() && e.gap().reason().starts_with("event_budget"); }));
	decoder.configure(2, 5000);
	feed(LS_WAKE, 130);
	EXPECT_FALSE(std::ranges::any_of(events, [](auto& e) { return e.has_wait(); }));
	EXPECT_EQ(events.back().policy_epoch(), 2u);
}

TEST_F(LinuxSourceTest, ReusedLeaderPidDoesNotInheritAnOldMutexGeneration) {
	feed(LS_INIT, 10, 12);
	feed(LS_INIT_END, 11);
	feed(LS_EXIT, 12, 0, 0, 20);
	decoder.consume({.ts = 20, .start = 600000000, .object = 12, .tgid = 20, .tid = 20, .kind = LS_LOCK});
	decoder.consume({.ts = 22, .start = 600000000, .tgid = 20, .tid = 20, .kind = LS_LOCK_END});
	ASSERT_TRUE(events.back().has_synchronization());
	EXPECT_TRUE(events.back().resources(0).partial());
}

TEST_F(LinuxSourceTest, ReclaimIsThreadScopedAndBlockIsDeviceOnly) {
	feed(LS_RECLAIM, 10);
	feed(LS_RECLAIM_END, 20);
	ASSERT_EQ(events.size(), 1u);
	EXPECT_EQ(events.front().actor().opaque_id(), "20:21");
	EXPECT_EQ(events.front().execution().kind(), v1::RESOURCE_SERVICE);
	feed(LS_ISSUE, 30, 1001, 8192);
	feed(LS_COMPLETE, 40, 1001, 4096);
	feed(LS_COMPLETE, 60, 1001, 4096);
	ASSERT_EQ(events.size(), 2u);
	EXPECT_FALSE(events.back().has_actor());
	EXPECT_EQ(events.back().execution().end().raw_ns(), 60u);
	feed(LS_ISSUE, 70, 1002, 4096);
	feed(LS_REQUEUE, 80, 1002);
	feed(LS_COMPLETE, 100, 1002, 4096);
	EXPECT_FALSE(std::ranges::any_of(events, [](auto& e) { return e.execution().end().raw_ns() == 100; }));
}

TEST_F(LinuxSourceTest, RequestReissueCannotCompleteAnEarlierPartialTransfer) {
	feed(LS_ISSUE, 10, 1001, 8192);
	feed(LS_COMPLETE, 11, 1001, 4096);
	feed(LS_REQUEUE, 12, 1001);
	decoder.lost(13, 0, "");
	ASSERT_EQ(events.size(), 1u);
	EXPECT_EQ(events.front().id().source_instance(), "block_io");
	EXPECT_EQ(events.front().gap().reason(), "request_requeued_or_incomplete:1");
	feed(LS_ISSUE, 20, 1002, 4096);
	feed(LS_COMPLETE, 21, 1001, 4096);
	EXPECT_EQ(events.size(), 1u);
	feed(LS_COMPLETE, 22, 1002, 4096);
	feed(LS_COMPLETE, 23, 1002, 4096);
	ASSERT_EQ(events.size(), 2u);
	EXPECT_TRUE(has(events.back(), "block_request", "4:20"));
	EXPECT_EQ(events.back().execution().end().raw_ns(), 22u);
}

TEST_F(LinuxSourceTest, RejectsInvalidBudgetBeforeAttaching) {
	Source source(0);
	config.max_events_per_second = 0;
	EXPECT_EQ(source.start(config, *this).code, causality::StatusCode::invalid_argument);
	EXPECT_FALSE(source.reconfigure({}).ok());
	source.stop();
	source.stop();
}

TEST(LinuxCgroup, SamplesLimitedAncestorsAndIgnoresCounterResetOrEscapingProcPath) {
	etrace::testing::TempDir root;
	using etrace::testing::write_file;
	write_file(root / "proc/12/cgroup", "0::/parent/child\n");
	write_file(root / "proc/12/status", "Cpus_allowed_list:\t2-3\n");
	write_file(root / "cg/parent/child/cpu.max", "max 100000\n");
	write_file(root / "cg/parent/cpu.max", "10000 100000\n");
	write_file(root / "cg/parent/cpuset.cpus.effective", "0-3\n");
	write_file(root / "cg/parent/cpu.stat", "nr_throttled 1\nthrottled_usec 10\n");
	QuotaSampler sampler(root / "proc", root / "cg");
	EXPECT_TRUE(sampler.poll(12, 100).empty());
	write_file(root / "cg/parent/cpu.stat", "nr_throttled 2\nthrottled_usec 40\n");
	auto samples = sampler.poll(12, 200);
	ASSERT_EQ(samples.size(), 1u);
	EXPECT_EQ(samples[0].begin, 100u);
	EXPECT_EQ(samples[0].delta.throttled_us, 30u);
	EXPECT_EQ(samples[0].delta.count, 1u);
	EXPECT_EQ(samples[0].cpus, "0-3");
	EXPECT_EQ(samples[0].affinity, "2-3");
	write_file(root / "cg/parent/cpu.stat", "nr_throttled 0\nthrottled_usec 0\n");
	EXPECT_TRUE(sampler.poll(12, 300).empty());
	write_file(root / "proc/12/cgroup", "0::/../cg/parent\n");
	write_file(root / "cg/parent/cpu.stat", "nr_throttled 1\nthrottled_usec 90\n");
	EXPECT_TRUE(sampler.poll(12, 400).empty());
}

TEST_F(LinuxSourceTest, SharedFutexSignalAndUnsupportedOperationsRemainOpaque) {
	feed(LS_FUTEX, 10, 1234, FUTEX_WAIT);
	feed(LS_FUTEX_END, 20, 0, -EINTR);
	feed(LS_FUTEX, 30, 1234, FUTEX_REQUEUE);
	feed(LS_FUTEX_END, 40, 0, 1);
	feed(LS_FUTEX, 50, 1234, FUTEX_WAKE_PRIVATE);
	feed(LS_FUTEX_END, 60, 0, 2);
	ASSERT_EQ(events.size(), 3u);
	EXPECT_EQ(events.front().wait().outcome(), v1::CANCELLED);
	for (auto& e : events) {
		EXPECT_FALSE(e.has_synchronization());
		EXPECT_NE(e.wait().completion_relation(), v1::LOCK_RELEASE);
		EXPECT_TRUE(e.resources(0).partial());
	}
}

TEST(LinuxCgroup, ParsesQuotaAndCounterWithoutTreatingMaxOrMissingDataAsThrottling) {
	auto counters = parse_quota("20000 100000", "nr_periods 3\nnr_throttled 2\nthrottled_usec 123\n");
	ASSERT_TRUE(counters);
	EXPECT_EQ(counters->quota_us, 20000u);
	EXPECT_EQ(counters->throttled_us, 123u);
	EXPECT_FALSE(parse_quota("max 100000", "throttled_usec 123"));
	EXPECT_FALSE(parse_quota("1000 0", "nr_throttled 2\nthrottled_usec 123"));
	EXPECT_FALSE(parse_quota("1000 100000", "throttled_usec nan"));
}

}  // namespace
}  // namespace etrace::agent::linux_source

TEST(LinuxStateMachine, MissingWakeBeforeDispatchChargesUnknown) {
	etrace::agent::scheduler::StateMachine sm;
	etrace::agent::scheduler::ThreadKey key{20, 21, 1000};
	sm.on_switch_out(key, 100, false, 0);
	auto record = sm.on_switch_in(key, 125, 1);
	EXPECT_EQ(record.previous, etrace::causality::v1::UNKNOWN);
	auto totals = sm.snapshot(key, 135);
	EXPECT_EQ(totals.unknown_ns, 25u);
	EXPECT_EQ(totals.running_ns, 10u);
	EXPECT_EQ(totals.blocked_ns, 0u);
}
