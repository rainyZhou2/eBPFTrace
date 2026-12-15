#pragma once

#include <cstddef>
#include <vector>

#include "analysis/counterfactual.h"
#include "causality/v1/diagnosis.pb.h"

namespace etrace::causality {

struct SolveBudget {
	size_t max_events = 50000;
	size_t max_edges = 100000;
	size_t max_input_bytes = 32 * 1024 * 1024;
};

v1::Diagnosis solve(const v1::WindowInput& input, const SolveBudget& budget = {});
v1::Simulation simulate(const v1::WindowInput& input, const std::vector<v1::Intervention>& changes,
                        const CalibrationCheck& calibration, const SolveBudget& budget = {});
v1::Simulation simulate(const v1::WindowInput& input, const std::vector<v1::Intervention>& changes, bool calibrated,
                        const SolveBudget& budget = {});

}  // namespace etrace::causality
