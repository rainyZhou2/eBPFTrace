#include <gtest/gtest.h>

#include <cstdint>
#include <string>
#include <vector>

#include "causality/replay.h"

namespace etrace::causality {
namespace {

constexpr uint64_t kMs = 1'000'000ULL;

void set_stamp(v1::ClockStamp* stamp, uint64_t ns) {
	stamp->set_domain("monotonic");
	stamp->set_calibration_epoch(1);
	stamp->set_uncertainty_ns(0);
	stamp->set_raw_ns(ns);
	stamp->set_normalized_ns(static_cast<int64_t>(ns));
}

v1::Identity make_fence(const std::string& name) {
	v1::Identity fence;
	fence.set_kind("execution_fence");
	fence.set_opaque_id(name);
	fence.set_generation(1);
	fence.set_scope("host-0");
	return fence;
}

v1::Event& add_service_slice(v1::WindowInput& input, uint64_t seq, uint64_t begin_ns, uint64_t end_ns,
                             v1::WorkKind kind, const std::string& fence_name) {
	auto& ev = *input.add_events();
	ev.set_schema_version(1);
	ev.set_job_id(input.job_id());
	ev.set_host_id("host-0");
	ev.set_provider("etrace-linux");
	ev.mutable_id()->set_source_instance("worker");
	ev.mutable_id()->set_sequence(seq);
	ev.mutable_execution()->set_kind(kind);
	ev.mutable_execution()->set_predecessors_complete(true);
	set_stamp(ev.mutable_stamp(), begin_ns);
	set_stamp(ev.mutable_execution()->mutable_end(), end_ns);
	*ev.add_resources() = make_fence(fence_name);
	return ev;
}

void add_exec_dependency(v1::Event& dependent, const v1::Event& prerequisite, const std::string& fence_name) {
	const auto fence = make_fence(fence_name);
	*dependent.add_resources() = fence;
	auto* dep = dependent.add_dependencies();
	*dep->mutable_prerequisite() = prerequisite.id();
	*dep->mutable_resource() = fence;
	dep->set_relation(v1::EXECUTION_ORDER);
}

v1::WindowInput make_section94_parallel_window() {
	v1::WindowInput input;
	input.set_tenant("tenant-prod");
	input.set_job_id("job-step-94");
	input.set_begin_ns(0);
	input.set_end_ns(static_cast<int64_t>(500 * kMs));
	input.set_revision(7);
	input.mutable_solver_policy()->set_rule_version("exec-v2");

	add_service_slice(input, 1, 0, 180 * kMs, v1::RESOURCE_SERVICE, "branch-a");
	add_service_slice(input, 2, 0, 162 * kMs, v1::RESOURCE_SERVICE, "branch-b");
	auto& target = add_service_slice(input, 3, 180 * kMs, 180 * kMs, v1::TARGET_BOUNDARY, "target-fence");
	add_exec_dependency(target, input.events(0), "branch-a");
	add_exec_dependency(target, input.events(1), "branch-b");
	*input.mutable_target() = target.id();
	return input;
}

TEST(JointInterventionReplay, MatchesSection94ParallelBranchesReleaseCapAndCoalescesDuplicateScenarios) {
	auto window = make_section94_parallel_window();

	v1::Intervention change_a;
	*change_a.mutable_event() = window.events(0).id();
	change_a.set_reduction_ns(40 * kMs);

	v1::Intervention change_b;
	*change_b.mutable_event() = window.events(1).id();
	change_b.set_reduction_ns(20 * kMs);

	JointReplayStats stats{};
	const auto sim = simulate_with_stats(window, {change_a, change_b}, true, &stats);
	ASSERT_EQ(sim.status(), "fixed_dag_prediction") << sim.DebugString();
	EXPECT_EQ(sim.predicted_baseline_ns(), 180 * kMs);
	EXPECT_EQ(sim.scenario_ns(), 142 * kMs);
	EXPECT_EQ(sim.benefit_ns(), 38 * kMs);
	EXPECT_EQ(sim.signed_delta_ns(), static_cast<int64_t>(38 * kMs));
	EXPECT_EQ(sim.interaction_ns(), static_cast<int64_t>(20 * kMs));

	ASSERT_EQ(sim.effects_size(), 2);
	EXPECT_EQ(sim.effects(0).standalone_delta_ns(), static_cast<int64_t>(18 * kMs));
	EXPECT_EQ(sim.effects(0).marginal_delta_ns(), static_cast<int64_t>(38 * kMs));
	EXPECT_EQ(sim.effects(1).standalone_delta_ns(), 0);
	EXPECT_EQ(sim.effects(1).marginal_delta_ns(), static_cast<int64_t>(20 * kMs));

	EXPECT_EQ(stats.total_scenario_requests, 6U);
	EXPECT_EQ(stats.unique_model_runs, 4U);
	EXPECT_EQ(stats.cache_hits, 2U);

	window.mutable_events(2)->set_replay_release_ns(170 * kMs);
	JointReplayStats capped_stats{};
	const auto capped = simulate_with_stats(window, {change_a, change_b}, true, &capped_stats);
	ASSERT_EQ(capped.status(), "fixed_dag_prediction") << capped.DebugString();
	EXPECT_EQ(capped.predicted_baseline_ns(), 180 * kMs);
	EXPECT_EQ(capped.scenario_ns(), 170 * kMs);
	EXPECT_EQ(capped.benefit_ns(), 10 * kMs);
	EXPECT_EQ(capped.signed_delta_ns(), static_cast<int64_t>(10 * kMs));
	EXPECT_EQ(capped_stats.unique_model_runs, 4U);
	EXPECT_EQ(capped_stats.cache_hits, 2U);
}

TEST(JointInterventionReplay, EnforcesTwoMPlusTwoUpperBoundAndCoalescesIdenticalSensitivityBounds) {
	v1::WindowInput input;
	input.set_tenant("tenant-prod");
	input.set_job_id("job-m4");
	input.set_begin_ns(0);
	input.set_end_ns(static_cast<int64_t>(500 * kMs));
	input.set_revision(9);

	const uint64_t branch_ms[4] = {200, 190, 185, 180};
	for (int i = 0; i < 4; ++i) {
		add_service_slice(input, static_cast<uint64_t>(i + 1), 0, branch_ms[i] * kMs, v1::RESOURCE_SERVICE,
		                  "b-" + std::to_string(i));
	}
	auto& target = add_service_slice(input, 5, 200 * kMs, 200 * kMs, v1::TARGET_BOUNDARY, "t-fence");
	std::vector<v1::Intervention> changes;
	for (int i = 0; i < 4; ++i) {
		add_exec_dependency(target, input.events(i), "b-" + std::to_string(i));
		v1::Intervention c;
		*c.mutable_event() = input.events(i).id();
		c.set_reduction_ns(30 * kMs);
		changes.push_back(c);
	}
	*input.mutable_target() = target.id();

	JointReplayStats stats4{};
	const auto sim4 = simulate_with_stats(input, changes, true, &stats4);
	ASSERT_EQ(sim4.status(), "fixed_dag_prediction") << sim4.DebugString();
	EXPECT_LE(stats4.unique_model_runs, 2 * changes.size() + 2);
	EXPECT_EQ(stats4.unique_model_runs, 10U);

	changes[0].set_minimum_reduction_ns(30 * kMs);
	changes[0].set_maximum_reduction_ns(40 * kMs);
	JointReplayStats sens_stats{};
	const auto sens = simulate_with_stats(input, {changes[0]}, true, &sens_stats);
	ASSERT_EQ(sens.status(), "fixed_dag_prediction") << sens.DebugString();
	EXPECT_EQ(sens_stats.total_scenario_requests, 4U);
	EXPECT_EQ(sens_stats.unique_model_runs, 3U);
	EXPECT_EQ(sens_stats.cache_hits, 1U);
}

}  // namespace
}  // namespace etrace::causality
