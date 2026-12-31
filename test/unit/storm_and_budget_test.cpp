#include <gtest/gtest.h>

#include <cstdint>
#include <string>
#include <vector>

#include "agent/policy/node_arbiter.h"
#include "coordinator/grant_store.h"
#include "core/causality/admission_plan.h"
#include "core/causality/rolling_budget.h"

namespace etrace::causality {
namespace {

TEST(RollingPpmBudget, EnforcesDualWindowPreflightAndIntervalIntersectionCharging) {
	const RollingBudgetConfig cfg{
	        .base_ppm = 6000,
	        .enhanced_ppm = 50000,
	        .reserve_ppm = 1000,
	        .max_duration_s = 30,
	};
	EXPECT_TRUE(fits_rolling_windows(0, 0, cfg, 20));
	EXPECT_FALSE(fits_rolling_windows(880000, 880000, cfg, 20));
	EXPECT_TRUE(fits_rolling_windows(0, 11ULL * 880000ULL, cfg, 20));
	EXPECT_FALSE(fits_rolling_windows(0, 12ULL * 880000ULL, cfg, 20));
	EXPECT_FALSE(fits_rolling_windows(0, 0, cfg, 31));
	EXPECT_FALSE(fits_rolling_windows(0, 0, cfg, 0));

	RollingPpmBudget tracker(cfg);
	EXPECT_TRUE(tracker.reserve("plan-1", 1, 3590, 20));
	EXPECT_TRUE(tracker.reserve("plan-1", 1, 3591, 20));
	EXPECT_FALSE(tracker.reserve("plan-2", 1, 3605, 20));
	EXPECT_TRUE(tracker.reserve("plan-2", 1, 3920, 20));
}

TEST(NodePolicyArbiter, EnforcesStrictestCeilingStepsDownUnderPressureAndRecoversOneStepAfterSixHealthyWindows) {
	agent::policy::NodePolicyArbiter arbiter({1, 2, 5, 10}, 5);
	const std::vector<agent::policy::TierProposal> proposals{
	        {.sample_percent = 10,
	         .max_events_per_interval = 2500,
	         .allow_enhanced = true,
	         .allow_trace_stacks = true},
	        {.sample_percent = 5,
	         .max_events_per_interval = 1500,
	         .allow_enhanced = false,
	         .allow_trace_stacks = true},
	};

	const auto initial = arbiter.evaluate({.budget_utilization = 0.40}, proposals);
	EXPECT_EQ(initial.sample_percent, 5U);
	EXPECT_EQ(initial.max_events_per_interval, 1500U);
	EXPECT_FALSE(initial.enhanced_enabled);

	const auto step1 = arbiter.evaluate({.budget_utilization = 0.85, .trace_saturated = true}, proposals);
	EXPECT_EQ(step1.sample_percent, 2U);
	EXPECT_FALSE(step1.trace_stacks_enabled);

	const auto step2 = arbiter.evaluate({.budget_utilization = 0.85}, proposals);
	EXPECT_EQ(step2.sample_percent, 1U);

	const auto floor_breach = arbiter.evaluate({.budget_utilization = 0.90}, proposals);
	EXPECT_TRUE(floor_breach.withdrawn_to_on_demand);

	agent::policy::NodePolicyArbiter recovery_arbiter({1, 2, 5}, 5);
	EXPECT_EQ(recovery_arbiter.evaluate({.budget_utilization = 0.85}, proposals).sample_percent, 2U);
	for (int i = 0; i < 5; ++i) {
		EXPECT_EQ(recovery_arbiter.evaluate({.budget_utilization = 0.50}, proposals).sample_percent, 2U);
	}
	EXPECT_EQ(recovery_arbiter.evaluate({.budget_utilization = 0.50}, proposals).sample_percent, 5U);

	auto bad_readback = step1;
	bad_readback.sample_percent = 5U;
	const auto audit = recovery_arbiter.verify_readback(step1, bad_readback);
	EXPECT_FALSE(audit.verified);
}

TEST(StormGrantStore, EnforcesIdempotencyRackTenantClusterCapsAndFencedWithdrawalBeforeReallocation) {
	const HierarchicalLimits limits{
	        .global = 80,
	        .cluster = 4,
	        .rack = 2,
	        .tenant_in_cluster = 2,
	        .host = 1,
	};
	coordinator::FencedGrantStore store("epoch-1", limits, 20000000000LL, 1000000000LL);

	StormCandidate req{
	        .request_id = "req-1",
	        .tenant = "tenant-a",
	        .cluster_uid = "c0",
	        .rack_id = "r0",
	        .job_attempt = "job-1",
	        .host_id = "node-0",
	        .cause_family = "nccl_skew",
	        .time_bucket = 10,
	        .binding_generation = 3,
	        .score = 12.0,
	        .requested_ttl_ns = 20000000000LL,
	};

	const auto first = store.request_grant(req, 1000);
	ASSERT_TRUE(first.has_value());
	for (int i = 0; i < 1000; ++i) {
		const auto dup = store.request_grant(req, 1000 + i * 1000000LL);
		ASSERT_TRUE(dup.has_value());
		EXPECT_EQ(dup->grant_id, first->grant_id);
		EXPECT_EQ(dup->fence, first->fence);
		EXPECT_EQ(dup->not_after_ns, first->not_after_ns);
	}

	int rack_accepted = 1;
	for (int host = 1; host < 25; ++host) {
		auto rack_req = req;
		rack_req.request_id = "rack-req-" + std::to_string(host);
		rack_req.tenant = "tenant-" + std::to_string(host);
		rack_req.host_id = "node-" + std::to_string(host);
		if (store.request_grant(rack_req, 2000).has_value())
			++rack_accepted;
	}
	EXPECT_EQ(rack_accepted, 2);

	coordinator::FencedGrantStore fleet_store("epoch-1", limits, 20000000000LL, 1000000000LL);
	int global_accepted = 0;
	for (int c = 0; c < 25; ++c) {
		for (int r = 0; r < 4; ++r) {
			for (int h = 0; h < 2; ++h) {
				StormCandidate item{
				        .request_id = "f-" + std::to_string(c) + "-" + std::to_string(r) + "-" +
				                      std::to_string(h),
				        .tenant = "t-" + std::to_string(r) + "-" + std::to_string(h),
				        .cluster_uid = "cluster-" + std::to_string(c),
				        .rack_id = "rack-" + std::to_string(c) + "-" + std::to_string(r),
				        .job_attempt = "job-" + std::to_string(c) + "-" + std::to_string(r),
				        .host_id = "host-" + std::to_string(c) + "-" + std::to_string(r) + "-" +
				                   std::to_string(h),
				        .cause_family = "wait",
				        .time_bucket = 1,
				        .binding_generation = 1,
				        .score = 5.0,
				        .requested_ttl_ns = 20000000000LL,
				};
				if (fleet_store.request_grant(item, 1000).has_value())
					++global_accepted;
			}
		}
	}
	EXPECT_EQ(global_accepted, 80);

	auto next_on_same_host = req;
	next_on_same_host.request_id = "req-after-expiry";
	EXPECT_FALSE(store.request_grant(next_on_same_host, first->not_after_ns + 500000000LL).has_value());
	EXPECT_TRUE(store.confirm_withdrawn(first->grant_id, first->fence, first->not_after_ns));
	EXPECT_TRUE(store.request_grant(next_on_same_host, first->not_after_ns + 500000000LL).has_value());
}

TEST(TenantCreditScheduler, RotatesFairlyDeductsDominantCostAndCarriesOverrunDebt) {
	TenantCreditScheduler scheduler(/*quantum=*/10, /*byte_unit=*/1024, /*cpu_unit=*/1000, /*event_unit=*/100);
	scheduler.register_tenant("noisy", /*weight=*/1, /*cap=*/20);
	scheduler.register_tenant("steady", /*weight=*/1, /*cap=*/20);
	scheduler.replenish_round();

	const auto noisy_admit = scheduler.try_admit("noisy", /*read_bytes=*/8 * 1024, /*cpu_us=*/500, /*events=*/50);
	ASSERT_TRUE(noisy_admit.has_value());
	EXPECT_EQ(*noisy_admit, 8U);

	EXPECT_FALSE(scheduler.try_admit("noisy", 4 * 1024, 500, 50).has_value());
	EXPECT_TRUE(scheduler.try_admit("steady", 5 * 1024, 500, 50).has_value());

	scheduler.reconcile("noisy", *noisy_admit, /*actual_bytes=*/15 * 1024, /*actual_cpu_us=*/500,
	                    /*actual_events=*/50);
	scheduler.replenish_round();
	EXPECT_EQ(scheduler.available_credit("noisy"), 5U);
}

}  // namespace
}  // namespace etrace::causality
