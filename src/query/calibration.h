#pragma once

#include "analysis/validation/holdout.h"
#include "causality/engine.h"
#include "platform/config.h"

namespace etrace::query {

struct CalibrationStep {
	std::string source_instance;
	uint64_t sequence = 0;
	uint64_t reduction_ns = 0;
	uint32_t capacity = 0;
	std::string match_operation;
	std::string match_resource_kind;
	std::string match_resource_id;
	uint32_t speedup_percent = 0;
	std::optional<uint64_t> minimum_reduction_ns;
	std::optional<uint64_t> maximum_reduction_ns;
	causality::v1::Intervention change() const;
	void validate() const;
};

struct CalibrationRun {
	std::string run_id;
	std::string time_block;
	uint64_t unmonitored_ns = 0;
	uint64_t control_ns = 0;
	uint64_t scenario_ns = 0;
	bool warmup = false;
	std::string discard_reason;
	std::optional<uint64_t> recoverable_idle_ns;
	std::string job_id;
	uint32_t workload_units = 0;
	uint32_t resource_units = 0;
	std::optional<causality::validation::LaunchProof> launch;
};

struct CalibrationRecordV2 {
	std::string tenant;
	std::string job_id;
	std::string target_source;
	uint64_t target_sequence = 0;
	std::string snapshot_digest;
	std::string expanded_targets_digest;
	std::string rule_version;
	std::string model;
	std::map<std::string, std::string> domain;
	std::string experiment_id;
	std::string approved_by;
	int64_t expires_at_ns = 0;
	bool revoked = false;
	uint64_t resolution_ns = 0;
	uint64_t clock_error_ns = 0;
	uint64_t noise_ns = 0;
	std::vector<CalibrationRun> training;
	std::vector<CalibrationRun> holdout;
	std::string plan_digest;
};

struct SimulationPolicy {
	bool publish_predictions = false;
	bool require_independent_holdout = true;
	double max_relative_error = 0.10;
	std::map<std::string, std::string> domain;
	std::vector<std::string> active_digests;
	uint32_t minimum_release_pairs = 0;
	void validate() const;
};

struct Calibration {
	std::string diagnosis_id;
	uint64_t revision = 0;
	uint64_t observed_baseline_ns = 0;
	uint64_t observed_scenario_ns = 0;
	std::string source_instance;
	uint64_t sequence = 0;
	uint64_t reduction_ns = 0;
	std::vector<CalibrationStep> interventions;
	uint32_t model_version = 1;
	CalibrationRecordV2 validation;

	void validate() const;
	std::vector<causality::v1::Intervention> changes() const;
	std::string scenario_key() const;
	std::string serialize() const;
};

void decode_fields(config::Fields& f, SimulationPolicy& policy);
void decode_fields(config::Fields& f, CalibrationRun& run);
void decode_fields(config::Fields& f, CalibrationRecordV2& record);
void decode_fields(config::Fields& f, CalibrationStep& step);
void decode_fields(config::Fields& f, Calibration& c);
causality::CalibrationCheck calibrated_model(const causality::v1::WindowInput& input, const std::string& id,
                                             const std::vector<Calibration>& records,
                                             const std::vector<causality::v1::Intervention>& changes = {},
                                             const causality::SolveBudget& budget = {});

causality::v1::Simulation validated_simulation(const causality::v1::WindowInput& input, const std::string& diagnosis_id,
                                               const std::vector<causality::v1::Intervention>& changes,
                                               const Calibration* record, const SimulationPolicy& policy,
                                               int64_t now_ns, const causality::SolveBudget& budget = {});

}  // namespace etrace::query
