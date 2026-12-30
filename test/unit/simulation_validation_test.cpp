#include <gtest/gtest.h>

#include "simulation_fixture.h"

namespace etrace::query {
namespace {

namespace v1 = causality::v1;

v1::WindowInput service() {
	v1::WindowInput input;
	input.set_tenant("tenant");
	input.set_job_id("job");
	input.set_end_ns(200);
	input.set_revision(3);
	auto& e = *input.add_events();
	e.set_schema_version(1);
	e.set_job_id("job");
	e.set_provider("cpu");
	e.set_host_id("host");
	e.mutable_id()->set_sequence(1);
	e.mutable_id()->set_source_instance("svc");
	e.mutable_execution()->set_kind(v1::RESOURCE_SERVICE);
	e.mutable_execution()->set_predecessors_complete(true);
	for (auto* t : {e.mutable_stamp(), e.mutable_execution()->mutable_end()}) {
		t->set_domain("monotonic");
		t->set_calibration_epoch(1);
		t->set_uncertainty_ns(0);
		t->set_normalized_ns(t == e.mutable_stamp() ? 0 : 100);
		t->set_raw_ns(t->normalized_ns());
	}
	*input.mutable_target() = e.id();
	return input;
}

TEST(ReplayDeviceTime, UsesRealDeviceIdentityAndClearsUnvalidatedDeltas) {
	auto input = service();
	auto& e = *input.mutable_events(0);
	e.set_provider("etrace-cupti");
	auto end = e.execution().end();
	auto& a = *e.mutable_activity();
	a.set_activity_kind("cuda_kernel");
	a.set_predecessors_complete(true);
	*a.mutable_end() = end;
	auto& gpu = *e.add_resources();
	gpu.set_kind("gpu");
	gpu.set_scope("host");
	gpu.set_generation(3);
	gpu.set_opaque_id("gpu0");
	auto& allocation = *e.mutable_allocation();
	*allocation.mutable_device() = gpu;
	allocation.set_complete(true);
	allocation.set_allocation_id("lease");
	allocation.set_billing_scope("tenant");
	allocation.set_model_digest(std::string(64, 'a'));
	allocation.set_end_ns(100);
	allocation.set_release_on_completion(true);
	auto record = testing::approved(input, {.source_instance = "svc", .sequence = 1, .reduction_ns = 20}, 100, 80);
	auto policy = testing::publication();
	auto run = [&]() {
		return validated_simulation(input, record.diagnosis_id, record.changes(), &record, policy, 100);
	};
	EXPECT_FALSE(run().has_gpu_allocated_delta_ns());
	policy.domain["allocation_model"] = allocation.model_digest();
	policy.domain["billing_scope"] = "other";
	record.validation.domain = policy.domain;
	EXPECT_FALSE(run().has_gpu_allocated_delta_ns());
	policy.domain["billing_scope"] = allocation.billing_scope();
	record.validation.domain = policy.domain;
	auto sim = run();
	ASSERT_TRUE(sim.has_gpu_busy_delta_ns()) << sim.DebugString();
	EXPECT_EQ(sim.gpu_busy_delta_ns(), 20);
	EXPECT_EQ(sim.gpu_allocated_delta_ns(), 20);
	allocation.set_release_on_completion(false);
	auto fixed = causality::simulate(input, record.changes(), true);
	ASSERT_TRUE(fixed.has_gpu_allocated_delta_ns());
	EXPECT_EQ(fixed.gpu_allocated_delta_ns(), 0);
	allocation.set_begin_ns(1);
	EXPECT_FALSE(causality::simulate(input, record.changes(), true).has_gpu_allocated_delta_ns());
	allocation.set_begin_ns(0);
	allocation.set_release_on_completion(true);
	for (auto& row : record.validation.holdout)
		row.scenario_ns = 110;
	EXPECT_FALSE(run().has_gpu_busy_delta_ns());
	gpu.clear_generation();
	EXPECT_FALSE(causality::simulate(input, record.changes(), true).has_gpu_busy_delta_ns());
}

class SimulationValidation : public ::testing::Test {
protected:
	v1::WindowInput input = service();
	SimulationPolicy policy = testing::publication();
	Calibration record =
	        testing::approved(input, {.match_operation = "RESOURCE_SERVICE", .speedup_percent = 20}, 101, 81);
	std::vector<v1::Intervention> request = record.changes();
	v1::Simulation run() { return validated_simulation(input, record.diagnosis_id, request, &record, policy, 100); }
	void rejected(std::string_view reason) {
		const auto sim = run();
		EXPECT_FALSE(sim.has_benefit_ns()) << sim.DebugString();
		EXPECT_FALSE(sim.has_signed_delta_ns());
		EXPECT_FALSE(sim.has_scenario_ns());
		EXPECT_FALSE(sim.has_benefit_bounds());
		EXPECT_TRUE(sim.effects().empty());
		ASSERT_FALSE(sim.rejection_reasons().empty());
		EXPECT_EQ(sim.rejection_reasons(0), reason) << sim.DebugString();
	}
};

TEST_F(SimulationValidation, V01IndependentEvidenceAndServerApprovalAreRequired) {
	EXPECT_THROW(config::parse<CalibrationRun>("{run_id: a, time_block: b, unmonitored_ns: 9, control_ns: 10}"),
	             Error);
	EXPECT_THROW(config::parse<CalibrationRecordV2>("{resolution_ns: 1, noise_ns: 0}"), Error);
	auto imported = config::parse<Calibration>(record.serialize());
	ASSERT_EQ(imported.serialize(), record.serialize());
	auto sim = run();
	ASSERT_EQ(sim.status(), "fixed_dag_prediction") << sim.DebugString();
	EXPECT_EQ(sim.signed_delta_ns(), 20);
	EXPECT_EQ(sim.validation().holdout_runs(), 8u);
	EXPECT_EQ(sim.validation().ci95_lower_ns(), 20);
	EXPECT_EQ(sim.validation().ci95_upper_ns(), 20);
	EXPECT_EQ(sim.validation_ref(), sha256_hex(record.serialize()));
	EXPECT_FALSE(validated_simulation(input, record.diagnosis_id, request, nullptr, policy, 100).has_benefit_ns());
	policy.publish_predictions = false;
	rejected("publication_disabled");
	policy.publish_predictions = true;
	record.validation.holdout.clear();
	rejected("missing_independent_holdout");
	policy.require_independent_holdout = false;
	EXPECT_THROW(policy.validate(), Error);
	policy.require_independent_holdout = true;
	policy.max_relative_error = 0.11;
	EXPECT_THROW(policy.validate(), Error);
}

TEST_F(SimulationValidation, JobLeakageAndLegacyMissingIdentityBlockNewPredictions) {
	auto& v = record.validation;
	v.holdout[0].job_id = v.training[0].job_id;
	v.holdout[0].warmup = true;
	rejected("non_independent_runs");
	for (auto* split : {&v.training, &v.holdout})
		for (auto& row : *split)
			row.job_id.clear();
	const auto legacy = record.serialize();
	EXPECT_EQ(legacy.find("training-job"), std::string::npos);
	EXPECT_EQ(config::parse<Calibration>(legacy).serialize(), legacy);
	rejected("missing_run_job_id");
}

TEST_F(SimulationValidation, ReleasePolicyBindsPlanDigestExactCalibrationAndIndependentHoldout) {
	policy.minimum_release_pairs = 30;
	rejected("missing_release_plan");
	auto& v = record.validation;
	v.plan_digest = sha256_hex("paired-plan");
	for (auto* split : {&v.training, &v.holdout}) {
		const auto seed = split->front();
		split->assign(30, seed);
		for (size_t i = 0; i < split->size(); ++i) {
			auto& row = split->at(i);
			row.run_id = row.time_block + "-" + std::to_string(i);
			row.job_id = row.run_id;
			row.launch = causality::validation::LaunchProof{row.time_block, row.time_block, row.run_id,
			                                                i % 2 ? "AB" : "BA", true};
		}
	}
	rejected("release_approval_missing");
	policy.active_digests = {sha256_hex(record.serialize())};
	auto approved = run();
	ASSERT_TRUE(approved.has_signed_delta_ns()) << approved.DebugString();
	EXPECT_EQ(approved.validation().holdout_runs(), 30u);
	EXPECT_EQ(approved.validation_ref(), policy.active_digests.front());
	EXPECT_EQ(config::parse<Calibration>(record.serialize()).serialize(), record.serialize());
	auto launch_job = v.training[0].job_id;
	v.training[0].job_id = v.job_id;
	policy.active_digests = {sha256_hex(record.serialize())};
	rejected("evaluation_job_reused");
	v.training[0].job_id = launch_job;
	policy.active_digests = {sha256_hex(record.serialize())};
	v.holdout[1].launch->rollback_verified = false;
	rejected("release_approval_missing");
	policy.active_digests = {sha256_hex(record.serialize())};
	rejected("rollback_unverified");
	v.holdout[1].launch->rollback_verified = true;
	v.holdout[0].warmup = true;
	policy.active_digests = {sha256_hex(record.serialize())};
	rejected("insufficient_release_pairs");
	policy.minimum_release_pairs = 0;
	rejected("missing_release_plan");
	policy.minimum_release_pairs = 129;
	EXPECT_THROW(policy.validate(), Error);
}

TEST_F(SimulationValidation, TrainingFitsWorkloadAndResourceExposureWithoutHoldoutLeakage) {
	auto& v = record.validation;
	v.domain["workload_units"] = "2";
	v.domain["resource_units"] = "2";
	policy.domain = v.domain;
	for (auto* split : {&v.training, &v.holdout}) {
		for (size_t i = 0; i < split->size(); ++i) {
			auto& row = split->at(i);
			row.workload_units = i == 5 || i == 7 ? 1 : 2;
			row.resource_units = i == 6 || i == 7 ? 1 : 2;
			row.unmonitored_ns = row.control_ns - 1 - 2 * row.workload_units - 3 * row.resource_units;
			if (i >= 5)
				row.scenario_ns = 140;
		}
	}
	auto parsed = config::parse<Calibration>(record.serialize());
	EXPECT_EQ(parsed.serialize(), record.serialize());
	const auto correct = run();
	ASSERT_TRUE(correct.has_benefit_ns()) << correct.DebugString();
	EXPECT_EQ(correct.validation().training_runs(), 5U);
	EXPECT_EQ(correct.validation().holdout_runs(), 5U);
	EXPECT_NEAR(correct.validation().monitoring_cost_ns(), 11, 1e-9);
	EXPECT_NEAR(correct.validation().corrected_baseline_ns(), 90, 1e-9);
	v.holdout.front().unmonitored_ns--;
	const auto independent = run();
	ASSERT_TRUE(independent.has_benefit_ns());
	EXPECT_EQ(independent.model_digest(), correct.model_digest());
	EXPECT_NE(independent.validation_ref(), correct.validation_ref());
	v.holdout[5].unmonitored_ns -= 5;
	v.holdout[6].unmonitored_ns += 5;
	rejected("monitoring_cost_drift");
	v.holdout = parsed.validation.holdout;
	v.holdout[7].resource_units = 3;
	rejected("monitoring_exposure_mismatch");
	v.holdout = parsed.validation.holdout;
	for (auto* split : {&v.training, &v.holdout})
		for (auto& row : *split)
			row.resource_units = row.workload_units;
	rejected("unidentifiable_monitoring_cost");
}

TEST_F(SimulationValidation, IdleCapacityRequiresIndependentMatchedEvidence) {
	EXPECT_FALSE(run().has_recoverable_idle_ns());
	record.validation.domain["idle_model"] = std::string(64, 'c');
	record.validation.domain["device"] = "gpu";
	policy.domain = record.validation.domain;
	for (auto& row : record.validation.training)
		row.recoverable_idle_ns = 12;
	for (auto& row : record.validation.holdout)
		row.recoverable_idle_ns = 13;
	auto parsed = config::parse<Calibration>(record.serialize());
	ASSERT_EQ(parsed.serialize(), record.serialize());
	EXPECT_EQ(run().recoverable_idle_ns(), 12);
	for (auto& row : record.validation.holdout)
		row.recoverable_idle_ns = 6;
	EXPECT_FALSE(run().has_recoverable_idle_ns());
}
TEST_F(SimulationValidation, MonitoringOffsetUsesTrainingOnlyAndRejectsDrift) {
	for (auto& run : record.validation.training)
		run.unmonitored_ns = 96;
	for (auto& run : record.validation.holdout)
		run.unmonitored_ns = 95;
	auto sim = run();
	ASSERT_TRUE(sim.has_benefit_ns());
	EXPECT_DOUBLE_EQ(sim.validation().monitoring_cost_ns(), 5);
	EXPECT_DOUBLE_EQ(sim.validation().corrected_baseline_ns(), 96);
	EXPECT_DOUBLE_EQ(sim.validation().holdout_monitoring_cost_ns(), 6);
	for (auto& run : record.validation.holdout)
		run.unmonitored_ns = 64;
	rejected("monitoring_cost_drift");
}

TEST_F(SimulationValidation, V02DriftRevocationAndLeakedRunsBlockPublication) {
	auto saved = record.validation;
	auto& v = record.validation;
	v.holdout[0].run_id = v.training[0].run_id;
	rejected("non_independent_runs");
	v = saved;
	v.holdout[0].time_block = v.training[0].time_block;
	rejected("non_independent_runs");
	v = saved;
	v.revoked = true;
	rejected("calibration_revoked");
	v = saved;
	v.expires_at_ns = 100;
	rejected("calibration_expired");
	v = saved;
	v.domain["driver"] = "changed";
	rejected("domain_mismatch");
	v = saved;
	v.rule_version = "legacy";
	rejected("rule_version_mismatch");
	v = saved;
	v.expanded_targets_digest = std::string(64, 'b');
	rejected("expanded_targets_mismatch");
	v = saved;
	v.snapshot_digest = std::string(64, 'b');
	rejected("snapshot_mismatch");
	v = saved;
	input.set_revision(4);
	rejected("scope_mismatch");
	input.set_revision(3);
	request[0].set_speedup_percent(30);
	rejected("scope_mismatch");
}

TEST_F(SimulationValidation, V03NoiseCrossingZeroDirectionAndErrorsSuppressPredictions) {
	auto& v = record.validation;
	for (auto& run : v.holdout)
		run.scenario_ns = run.control_ns;
	EXPECT_EQ(run().status(), "indistinguishable_from_noise");
	rejected("indistinguishable_from_noise");
	for (auto& run : v.holdout)
		run.scenario_ns = 100;
	v.clock_error_ns = 2;
	rejected("indistinguishable_from_noise");
	v.clock_error_ns = 0;
	for (size_t i = 0; i < v.holdout.size(); ++i)
		v.holdout[i].scenario_ns = i % 2 ? 141 : 21;
	rejected("holdout_interval_crosses_zero");
	for (auto& run : v.holdout)
		run.scenario_ns = 121;
	rejected("direction_mismatch");
	for (auto& run : v.holdout)
		run.scenario_ns = 91;
	rejected("delta_error");
	for (auto& run : v.holdout)
		run.control_ns = 150;
	rejected("baseline_error");
	for (auto& run : v.holdout)
		run.warmup = true;
	rejected("missing_independent_holdout");
}

}  // namespace
}  // namespace etrace::query
