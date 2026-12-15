#pragma once

#include "causality/engine.h"
#include "platform/config.h"

namespace etrace::query {

struct CalibrationStep {
	std::string source_instance;
	uint64_t sequence = 0;
	uint64_t reduction_ns = 0;
	uint32_t capacity = 0;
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

	void validate() const;
	std::vector<causality::v1::Intervention> changes() const;
	std::string scenario_key() const;
};

void decode_fields(config::Fields& f, CalibrationStep& step);
void decode_fields(config::Fields& f, Calibration& c);
causality::CalibrationCheck calibrated_model(const causality::v1::WindowInput& input, const std::string& id,
                                             const std::vector<Calibration>& records,
                                             const std::vector<causality::v1::Intervention>& changes = {},
                                             const causality::SolveBudget& budget = {});

}  // namespace etrace::query
