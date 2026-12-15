#include <gtest/gtest.h>

#include <linux/futex.h>
#include <algorithm>
#include <cerrno>

#include "agent/source/linux/cgroup.h"
#include "agent/source/linux/decoder.h"
#include "agent/source/linux/source.h"
#include "agent/source/scheduler/state_machine.h"
#include "testutil.h"

namespace etrace::agent::linux_source {
namespace {
namespace v1 = causality::v1;

struct LinuxSourceTest : ::testing::Test, causality::IEventSink {
	std::vector<v1::Event> events;
	bool reject = false;
	causality::SourceConfig config{.host_id = "host", .job_id = "job"};
	Decoder decoder{config, *this};

	causality::Status emit(v1::Event ev) override {
		if (reject) {
			return causality::Status::BudgetExhausted("full");
		}
		events.push_back(std::move(ev));
		return causality::Status::Ok();
	}
	causality::Status flush(std::stop_token) override { return causality::Status::Ok(); }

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
