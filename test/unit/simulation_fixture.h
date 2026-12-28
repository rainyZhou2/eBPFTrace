#pragma once

#include "platform/digest.h"
#include "query/calibration.h"

namespace etrace::query::testing {

inline SimulationPolicy publication() {
	SimulationPolicy policy;
	policy.publish_predictions = true;
	policy.domain = {{"device", "cpu"},     {"topology", "host"},     {"driver", "native"},
	                 {"runtime", "native"}, {"algorithm", "direct"},  {"parallelism", "2"},
	                 {"input", "fixed"},    {"concurrency", "2"},     {"scheduler", "fifo"},
	                 {"cache", "warm"},     {"workload", "services"}, {"rank_layout", "fixed"},
	                 {"batch", "1"}};
	return policy;
}

inline Calibration approved(causality::v1::WindowInput input, CalibrationStep step, uint64_t baseline,
                            uint64_t scenario) {
	Calibration cal;
	cal.diagnosis_id = std::string(64, 'a');
	cal.model_version = 2;
	cal.revision = input.revision();
	cal.interventions.push_back(std::move(step));
	auto replay = causality::simulate(input, cal.changes(), true);
	auto& record = cal.validation;
	record.tenant = input.tenant();
	record.job_id = input.job_id();
	record.target_source = input.target().source_instance();
	record.target_sequence = input.target().sequence();
	input.clear_revision();
	record.snapshot_digest = sha256_hex(input.SerializeAsString());
	record.expanded_targets_digest = replay.expanded_targets_digest();
	record.model = replay.model();
	record.rule_version = "execution-v2";
	record.domain = publication().domain;
	record.approved_by = "lab";
	record.experiment_id = "paired";
	record.expires_at_ns = INT64_MAX;
	record.resolution_ns = 1;
	for (int i = 0; i < 8; ++i) {
		record.training.push_back({"train-" + std::to_string(i), "first", baseline, baseline, scenario});
		record.holdout.push_back({"test-" + std::to_string(i), "second", baseline, baseline, scenario});
		record.training.back().job_id = "training-job";
		record.holdout.back().job_id = "holdout-job";
	}
	return cal;
}

}  // namespace etrace::query::testing
