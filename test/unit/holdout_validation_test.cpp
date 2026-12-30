#include <gtest/gtest.h>

#include <limits>

#include "analysis/validation/holdout.h"

namespace etrace::causality::validation {
namespace {
Experiment pairs(uint64_t scenario = 80) {
	Experiment data{.resolution_ns = 1};
	for (unsigned i = 0; i < 8; ++i) {
		auto id = std::to_string(i);
		data.training.push_back({"train-" + id, "first", "job-a", 96, 100, scenario});
		data.holdout.push_back({"test-" + id, "second", "job-b", 96, 100, scenario});
	}
	return data;
}

TEST(HoldoutValidation, RetainsNegativeEffectsAndRejectsDirectionMismatch) {
	auto experiment = pairs(120);
	experiment.idle_model = true;
	for (auto* split : {&experiment.training, &experiment.holdout})
		for (auto& run : *split)
			run.recoverable_idle_ns = 30;
	const Holdout fit(experiment, 0.1);
	ASSERT_TRUE(fit.rejection().empty());
	ASSERT_EQ(fit.baseline_ns(), 100u);
	const auto assessment = fit.evaluate(100, -20);
	EXPECT_TRUE(assessment.rejection.empty());
	EXPECT_EQ(assessment.stats.measured_delta_ns(), -20);
	EXPECT_EQ(assessment.stats.ci95_lower_ns(), -20);
	EXPECT_EQ(assessment.stats.ci95_upper_ns(), -20);
	EXPECT_FALSE(assessment.recoverable_idle_ns);
	EXPECT_EQ(fit.evaluate(100, 20).rejection, "direction_mismatch");
	EXPECT_EQ(fit.evaluate(100, 0).rejection, "direction_mismatch");
	EXPECT_EQ(fit.evaluate(100, -17).rejection, "delta_error");
	EXPECT_EQ(fit.evaluate(100, -23).rejection, "delta_error");
}

TEST(HoldoutValidation, ExclusionsAreAuditableAndNeverContributeToFitting) {
	auto data = pairs();
	data.training.front().warmup = true;
	data.training.front().control_ns = 10000;
	data.holdout.front().scenario_ns = 10000;
	data.holdout.front().discard_reason = "rollback_failure";
	const Holdout fit(data, 0.10);
	data.holdout.clear();
	ASSERT_EQ(fit.baseline_ns(), 100u);
	EXPECT_EQ(fit.training_counts().warmup, 1u);
	EXPECT_EQ(fit.holdout_counts().discarded.at("rollback_failure"), 1u);
	const auto result = fit.evaluate(100, 20);
	ASSERT_TRUE(result.rejection.empty());
	EXPECT_EQ(result.stats.training_runs(), 7u);
	EXPECT_EQ(result.stats.holdout_runs(), 7u);
	EXPECT_EQ(result.stats.measured_delta_ns(), 20);
	EXPECT_DOUBLE_EQ(result.stats.monitoring_cost_ns(), 4);
	EXPECT_DOUBLE_EQ(result.stats.corrected_baseline_ns(), 96);
}

TEST(HoldoutValidation, NoiseFloorAndPairedIntervalHaveSeparateFailureReasons) {
	auto data = pairs(96);
	data.clock_error_ns = 2;
	data.noise_ns = 3;
	auto noisy = Holdout(data, 0.10).evaluate(100, 4);
	EXPECT_EQ(noisy.stats.noise_band_ns(), 4u);
	EXPECT_EQ(noisy.rejection, "indistinguishable_from_noise");
	for (size_t i = 0; i < data.holdout.size(); ++i)
		data.holdout[i].scenario_ns = i % 2 ? 140 : 20;
	const Holdout fit(data, 0.10);
	auto crossing = fit.evaluate(100, 20);
	EXPECT_EQ(crossing.rejection, "holdout_interval_crosses_zero");
	EXPECT_LT(crossing.stats.ci95_lower_ns(), 0);
	EXPECT_GT(crossing.stats.ci95_upper_ns(), 0);
	EXPECT_EQ(crossing.stats.SerializeAsString(), fit.evaluate(100, 20).stats.SerializeAsString());
}

TEST(HoldoutValidation, RejectsJobBlockAndRunLeakageBeforeExclusions) {
	for (auto field : {&PairedRun::run_id, &PairedRun::job_id, &PairedRun::time_block}) {
		auto data = pairs();
		data.holdout.front().*field = data.training.front().*field;
		data.holdout.front().warmup = true;
		const Holdout fit(data, 0.10);
		EXPECT_FALSE(fit.baseline_ns());
		EXPECT_EQ(fit.evaluate(100, 20).rejection, "non_independent_runs");
	}
	auto data = pairs();
	data.training.front().job_id.clear();
	EXPECT_EQ(Holdout(data, 0.10).rejection(), "missing_run_job_id");
	data = pairs();
	data.holdout.resize(4);
	EXPECT_EQ(Holdout(data, 0.10).rejection(), "missing_independent_holdout");
}

TEST(HoldoutValidation, ReleasePairsRequireIndependentLaunchesWithRestorationAndBothOrders) {
	auto data = pairs();
	data.minimum_release_pairs = 8;
	EXPECT_EQ(Holdout(data, 0.1).rejection(), "missing_launch_proof");
	for (auto* split : {&data.training, &data.holdout}) {
		for (size_t i = 0; i < split->size(); ++i) {
			auto& row = split->at(i);
			row.job_id = row.run_id;
			row.launch = LaunchProof{row.time_block, row.time_block, row.run_id, i % 2 ? "AB" : "BA", true};
		}
	}
	EXPECT_TRUE(Holdout(data, 0.1).evaluate(100, 20).rejection.empty());
	data.minimum_release_pairs = 9;
	EXPECT_EQ(Holdout(data, 0.1).rejection(), "insufficient_release_pairs");
	data.minimum_release_pairs = 7;
	data.holdout[0].warmup = true;
	for (auto field : {&LaunchProof::machine_id, &LaunchProof::incident_family, &LaunchProof::parent_incident}) {
		auto shared = data;
		(*shared.holdout[0].launch).*field = (*shared.training[0].launch).*field;
		EXPECT_EQ(Holdout(shared, 0.1).rejection(), "holdout_scope_leakage");
	}
	data.holdout[0].launch->rollback_verified = false;
	EXPECT_EQ(Holdout(data, 0.1).rejection(), "rollback_unverified");
	data.holdout[0].launch->rollback_verified = true;
	for (auto& row : data.holdout)
		row.launch->pair_order = "AB";
	EXPECT_EQ(Holdout(data, 0.1).rejection(), "missing_counterbalanced_pairs");
	data.holdout[1].job_id = data.holdout[2].job_id;
	EXPECT_EQ(Holdout(data, 0.1).rejection(), "duplicate_launch_job");
}

TEST(HoldoutValidation, MonitoringDriftAndIdleEvidenceAreIndependent) {
	auto data = pairs();
	data.idle_model = true;
	for (auto* split : {&data.training, &data.holdout})
		for (auto& run : *split)
			run.recoverable_idle_ns = 11;
	EXPECT_EQ(Holdout(data, 0.10).evaluate(100, 20).recoverable_idle_ns, 11);
	data.holdout.front().recoverable_idle_ns.reset();
	auto result = Holdout(data, 0.10).evaluate(100, 20);
	EXPECT_TRUE(result.rejection.empty());
	EXPECT_FALSE(result.recoverable_idle_ns);
	for (auto& run : data.holdout)
		run.unmonitored_ns = 65;
	auto drift = Holdout(data, 0.10).evaluate(100, 20);
	EXPECT_EQ(drift.rejection, "monitoring_cost_drift");
	EXPECT_FALSE(drift.stats.has_measured_delta_ns());
	EXPECT_EQ(Holdout(data, 0.10).evaluate(120, 20).rejection, "baseline_error");
}

TEST(HoldoutValidation, AuxiliaryExposuresFitOnlyCost) {
	auto data = pairs();
	data.target = {2, 2};
	for (auto* split : {&data.training, &data.holdout}) {
		for (size_t i = 0; i < split->size(); ++i) {
			auto& run = split->at(i);
			run.exposure = {i == 5 || i == 7 ? 1u : 2u, i >= 6 ? 1u : 2u};
			run.unmonitored_ns = run.control_ns - 2 * run.exposure.first - 3 * run.exposure.second;
			if (i >= 5)
				run.scenario_ns = 500;
		}
	}
	const Holdout fit(data, 0.10);
	EXPECT_EQ(fit.training_counts().auxiliary, 3u);
	EXPECT_EQ(fit.holdout_counts().included, 5u);
	auto result = fit.evaluate(100, 20);
	ASSERT_TRUE(result.rejection.empty());
	EXPECT_EQ(result.stats.measured_delta_ns(), 20);
	EXPECT_DOUBLE_EQ(result.stats.monitoring_cost_ns(), 10);
	data.holdout.back().exposure.second = 4;
	EXPECT_EQ(Holdout(data, 0.10).rejection(), "monitoring_exposure_mismatch");
}

TEST(HoldoutValidation, BoundsInputsBeforeArithmetic) {
	auto data = pairs();
	data.clock_error_ns = UINT64_MAX;
	EXPECT_FALSE(Holdout(data, 0.10).baseline_ns());
	data = pairs();
	data.training.front().unmonitored_ns = UINT64_MAX;
	EXPECT_EQ(Holdout(data, 0.10).rejection(), "invalid_paired_run");
	data = pairs();
	EXPECT_FALSE(Holdout(data, std::numeric_limits<double>::quiet_NaN()).baseline_ns());
	EXPECT_FALSE(Holdout(data, 0.11).baseline_ns());
	data.holdout.resize(129);
	EXPECT_EQ(Holdout(data, 0.10).rejection(), "invalid_validation_experiment");
}
}  // namespace
}  // namespace etrace::causality::validation
