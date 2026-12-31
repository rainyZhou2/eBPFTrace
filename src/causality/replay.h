#pragma once

#include <cstddef>
#include <vector>

#include "causality/engine.h"

namespace etrace::causality {

struct JointReplayStats {
	size_t total_scenario_requests = 0;
	size_t unique_model_runs = 0;
	size_t cache_hits = 0;
};

bool matches_class(const v1::Event& event, const v1::Intervention& change);
bool valid_intervention(const v1::Intervention& change);

v1::Simulation simulate_with_stats(const v1::WindowInput& input, const std::vector<v1::Intervention>& changes,
                                   const CalibrationCheck& calibration, JointReplayStats* stats,
                                   const SolveBudget& budget = {});
v1::Simulation simulate_with_stats(const v1::WindowInput& input, const std::vector<v1::Intervention>& changes,
                                   bool calibrated, JointReplayStats* stats, const SolveBudget& budget = {});

}  // namespace etrace::causality
