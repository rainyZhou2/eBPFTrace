#include <gtest/gtest.h>

#include "analysis/probe_plan.h"
#include "analysis/probe_shadow.h"
#include "causality/manifest.h"

namespace etrace::causality {
namespace {
class ProbeShadowTest : public testing::Test {
protected:
	v1::WindowInput window;
	v1::Diagnosis diagnosis;

	static v1::ProbeCost cost(uint64_t cpu) {
		v1::ProbeCost result;
		result.set_user_cpu_ppm(cpu);
		result.set_bpf_cpu_ppm(0);
		result.set_rss_bytes(0);
		result.set_map_bytes(0);
		result.set_export_bytes_per_second(0);
		result.set_queue_ppm(0);
		result.set_latency_ns(0);
		return result;
	}

	v1::CapabilitySnapshot& caps() { return *window.mutable_events(1)->mutable_capabilities(); }

	void SetUp() override {
		window.set_tenant("org");
		window.set_job_id("job");
		window.set_end_ns(100);
		window.set_revision(5);
		for (auto id : {"agent-wait", "agent-capabilities"}) {
			auto& event = *window.add_events();
			event.mutable_id()->set_sequence(1);
			event.mutable_id()->set_source_instance(id);
			event.set_schema_version(1);
			event.set_host_id("host");
			event.set_job_id("job");
			event.set_provider("etrace-linux");
			event.set_workload_class("train");
			event.mutable_stamp()->set_domain("unix");
			event.mutable_stamp()->set_normalized_ns(10);
			event.mutable_stamp()->set_uncertainty_ns(0);
			event.mutable_stamp()->set_calibration_epoch(1);
		}
		window.mutable_events(0)->mutable_wait()->set_mode(v1::ALL);
		*window.mutable_target() = window.events(0).id();
		diagnosis.set_tenant(window.tenant());
		diagnosis.set_job_id(window.job_id());
		diagnosis.set_graph_revision(window.revision());
		*diagnosis.mutable_target() = window.target();
		auto& profile = *caps().mutable_profile();
		profile.set_job_id("job");
		profile.set_version("v1");
		profile.set_kernel("linux-6.6");
		profile.set_workload("train");
		*profile.mutable_allowance() = cost(100);
	}

	v1::SourceCapability& add(std::string name, std::string code, uint32_t cpu = 20, uint32_t attempts = 100,
	                          uint32_t resolved = 100) {
		auto& source = *caps().add_sources();
		source.set_name(name);
		source.set_configurable(true);
		source.set_authorized(true);
		source.set_version("v1");
		source.add_resolves(code);
		source.set_estimated_events_per_second(10);
		auto& estimate = *caps().mutable_profile()->add_sources();
		estimate.set_name(name);
		estimate.set_version("v1");
		estimate.set_attempts(attempts);
		estimate.set_resolved(resolved);
		estimate.set_gap(code);
		*estimate.mutable_cost() = cost(cpu);
		return source;
	}

	void gap(std::string code, std::string claim = "critical_path") {
		auto& gap = *diagnosis.add_evidence_gaps();
		gap.set_code(code);
		gap.set_affected_claim(claim);
	}

	v1::WindowInput sealed() const {
		auto input = window;
		input.mutable_solver_policy()->set_algorithm_version("v1");
		seal_snapshot(input, input.end_ns());
		return input;
	}

	ProbeShadow run(const SolveBudget& budget = {}) {
		auto shadow = shadow_probes(sealed(), diagnosis, budget);
		EXPECT_TRUE(shadow);
		return shadow.value_or(ProbeShadow{});
	}
};

TEST_F(ProbeShadowTest, WilsonBoundAndBottleneckLeaveLegacyPlannerAndEvidenceUnchanged) {
	EXPECT_FALSE(shadow_probes(window, diagnosis));
	gap("missing_mutex_release");
	add("pthread_lock", "missing_mutex_release", 20, 30, 30);
	const auto before = window.SerializeAsString(), result = diagnosis.SerializeAsString();
	const auto shadow = run();
	ASSERT_EQ(shadow.status, "shadow_ranked");
	ASSERT_EQ(shadow.actions.size(), 1);
	const auto& action = shadow.actions.front();
	ASSERT_TRUE(action.lower_bound && action.score);
	const double bound = 30 / (30 + 1.645 * 1.645);
	EXPECT_NEAR(*action.lower_bound, bound, 1e-10);
	EXPECT_NEAR(*action.score, 4 * bound / 0.2, 1e-10);
	EXPECT_EQ(window.SerializeAsString(), before);
	EXPECT_EQ(diagnosis.SerializeAsString(), result);
	EXPECT_EQ(plan_probes(window.events(1), {"missing_mutex_release"}, 1000, 8, 30).sources_size(), 1);
}

TEST_F(ProbeShadowTest, ComplementaryActionsShareDependencyAndUseIntersectionBound) {
	gap("missing_mutex_release");
	gap("unverified_resource_lifetime");
	add("base", "other", 10, 0, 0);
	add("pthread_lock", "missing_mutex_release").add_prerequisites("base");
	EXPECT_TRUE(run().selected_sources.empty());
	add("identity", "unverified_resource_lifetime").add_prerequisites("base");
	auto shadow = run();
	ASSERT_EQ(shadow.actions.size(), 3);
	ASSERT_EQ(shadow.selected_sources.size(), 3);
	EXPECT_EQ(shadow.selected_sources.front(), "base");
	EXPECT_EQ(shadow.incremental_cost.user_cpu_ppm(), 50u);
	EXPECT_EQ(shadow.estimated_events_per_second, 30u);
	EXPECT_TRUE(shadow.unresolved.empty());
	EXPECT_NEAR(shadow.utility, 4 * (2 * (100 / (100 + 1.959964 * 1.959964)) - 1), 1e-6);
	caps().mutable_sources(0)->clear_authorized();
	EXPECT_TRUE(run().selected_sources.empty());
	caps().mutable_sources(0)->set_authorized(true);
	caps().mutable_sources(0)->add_prerequisites("identity");
	EXPECT_TRUE(run().selected_sources.empty());
}

TEST_F(ProbeShadowTest, AlternativesDoNotDoubleCountAndTiesUseStableNames) {
	gap("missing_runqueue_placement");
	add("z", "missing_runqueue_placement");
	add("a", "missing_runqueue_placement");
	EXPECT_EQ(run().selected_sources, std::vector<std::string>{"a"});
	caps().mutable_sources()->SwapElements(0, 1);
	EXPECT_EQ(run().selected_sources, std::vector<std::string>{"a"});
	caps().mutable_sources(0)->set_exclusivity_group("scheduler");
	caps().mutable_sources(1)->set_exclusivity_group("scheduler");
	caps().mutable_sources(1)->set_active(true);
	EXPECT_TRUE(run().selected_sources.empty());
}

TEST_F(ProbeShadowTest, PartialLockRequiresLifetimeEvenIfOnlyReleaseWasReported) {
	gap("missing_lock_release");
	gap("missing_mutex_release");
	add("pthread_lock", "missing_mutex_release");
	auto& lock = *window.mutable_events(0)->add_resources();
	lock.set_kind("lock");
	lock.set_scope("host");
	lock.set_opaque_id("object");
	lock.set_partial(true);
	auto shadow = run();
	EXPECT_TRUE(shadow.selected_sources.empty());
	EXPECT_EQ(shadow.utility, 0);
	EXPECT_EQ(shadow.unresolved,
	          (std::vector<std::string>{"missing_mutex_release", "unverified_resource_lifetime"}));
	lock.set_partial(false);
	lock.set_generation(12);
	shadow = run();
	EXPECT_EQ(shadow.selected_sources, std::vector<std::string>{"pthread_lock"});
	EXPECT_TRUE(shadow.unresolved.empty());
}

TEST_F(ProbeShadowTest, NoImplicitAuthorityNoColdFeedbackNoStaleVersion) {
	gap("missing_runqueue_quota");
	auto& source = add("quota", "missing_runqueue_quota", 10, 29, 29);
	auto result = run();
	ASSERT_EQ(result.actions.size(), 1);
	EXPECT_TRUE(result.actions.front().cold);
	EXPECT_FALSE(result.actions.front().lower_bound);
	EXPECT_EQ(result.actions.front().reason, "cold_advisory");
	EXPECT_TRUE(result.selected_sources.empty());
	EXPECT_EQ(plan_probes(window.events(1), {"missing_runqueue_quota"}, 1000, 8, 30).sources_size(), 1);
	source.clear_authorized();
	EXPECT_EQ(run().actions.at(0).reason, "missing_authority");
	source.set_authorized(false);
	EXPECT_EQ(run().actions.at(0).reason, "permission_denied");
	source.set_authorized(true);
	source.set_version("v2");
	EXPECT_EQ(run().actions.at(0).reason, "missing_versioned_cost");
	caps().clear_profile();
	EXPECT_EQ(run().actions.at(0).reason, "missing_cost_profile");
}

TEST_F(ProbeShadowTest, RejectsZeroBudgetAndIncompatibleScopeBeforeScoring) {
	gap("missing_runqueue_quota");
	add("quota", "missing_runqueue_quota");
	auto& profile = *caps().mutable_profile();
	profile.mutable_sources(0)->mutable_cost()->set_queue_ppm(1);
	EXPECT_EQ(run().actions.at(0).reason, "budget_exceeded");
	profile.mutable_allowance()->clear_queue_ppm();
	EXPECT_EQ(run().actions.at(0).reason, "missing_cost_profile");
	profile.set_workload("infer");
	EXPECT_EQ(run().status, "workload_mismatch");
	profile.set_workload("train");
	profile.set_job_id("other");
	EXPECT_EQ(run().status, "invalid_catalog");
	profile.set_job_id("job");
	window.mutable_events(1)->set_policy_epoch(2);
	EXPECT_EQ(run().status, "missing_catalog");
	window.mutable_events(1)->set_policy_epoch(0);
	window.set_end_ns(31000000000);
	EXPECT_EQ(run().status, "expired_catalog");
	diagnosis.set_graph_revision(4);
	EXPECT_EQ(run().status, "scope_mismatch");
}

TEST_F(ProbeShadowTest, BlocksUnavailableClockAndUnknownProtocol) {
	gap("missing_clock_calibration");
	gap("missing_protocol_progress");
	add("clock", "missing_clock_calibration");
	add("device", "missing_protocol_progress");
	auto shadow = run();
	ASSERT_EQ(shadow.actions.size(), 2);
	EXPECT_EQ(shadow.unresolved.size(), 2);
	EXPECT_TRUE(shadow.selected_sources.empty());
	for (const auto& action : shadow.actions)
		EXPECT_EQ(action.reason, "cannot_recover_online");
}

TEST_F(ProbeShadowTest, NoPartialSelectionOnCancellationOrInvalidSnapshot) {
	gap("missing_runqueue_quota");
	add("quota", "missing_runqueue_quota");
	ASSERT_TRUE(shadow_probes(window, diagnosis));
	EXPECT_EQ(shadow_probes(window, diagnosis)->status, "unsealed_input");
	SolveBudget budget;
	std::stop_source cancel;
	budget.stop = cancel.get_token();
	cancel.request_stop();
	EXPECT_EQ(run(budget).status, "cancelled");
	budget.stop = {};
	budget.deadline = std::chrono::steady_clock::now();
	EXPECT_EQ(run(budget).status, "deadline_exceeded");
	caps().mutable_telemetry()->set_policy_state("STATIC");
	EXPECT_EQ(run().status, "policy_unavailable");
	caps().mutable_telemetry()->set_policy_state("BASELINE");
	diagnosis.mutable_manifest()->set_coverage_digest("other");
	EXPECT_EQ(run().status, "scope_mismatch");
}

TEST_F(ProbeShadowTest, BoundedSearchPreservesTruncation) {
	for (unsigned i = 0; i < 32; ++i) {
		const auto name = "signal-" + std::to_string(i);
		gap(name);
		add(name, name, 1);
	}
	auto shadow = run();
	EXPECT_FALSE(shadow.planner_truncated);
	EXPECT_EQ(shadow.selected_sources.size(), 8);
	EXPECT_EQ(shadow.unresolved.size(), 24);
	add("extra", "signal-1");
	shadow = run();
	EXPECT_TRUE(shadow.planner_truncated);
	EXPECT_TRUE(shadow.selected_sources.empty());
}
}  // namespace
}  // namespace etrace::causality
