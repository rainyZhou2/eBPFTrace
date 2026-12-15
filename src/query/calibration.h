#pragma once

#include "causality/engine.h"
#include "platform/config.h"

namespace etrace::query {

struct Calibration {
	std::string diagnosis_id;
	uint64_t revision = 0;
	uint64_t observed_baseline_ns = 0;
	uint64_t observed_scenario_ns = 0;
	std::string source_instance;
	uint64_t sequence = 0;
	uint64_t reduction_ns = 0;
	void validate() const;
};

void decode_fields(config::Fields& f, Calibration& c);
causality::CalibrationCheck calibrated_model(const causality::v1::WindowInput& input, const std::string& id,
                                             const std::vector<Calibration>& records);

}  // namespace etrace::query
