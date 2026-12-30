#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "causality/engine.h"

namespace etrace::causality {
struct ShadowAction {
	std::string source, version, reason, gap;
	std::vector<std::string> prerequisites;
	bool selected = false, cold = true;
	uint32_t attempts = 0, resolved = 0;
	std::optional<double> lower_bound, score;
	v1::ProbeCost cost;
};

struct ProbeShadow {
	std::string status;
	bool planner_truncated = false;
	double utility = 0;
	uint32_t estimated_events_per_second = 0;
	v1::ProbeCost incremental_cost;
	std::vector<std::string> selected_sources, unresolved;
	std::vector<ShadowAction> actions;
};

// Requires the verified sealed input used for diagnosis. No executable plan or trial is produced.
std::optional<ProbeShadow> shadow_probes(const v1::WindowInput& window, const v1::Diagnosis& diagnosis,
                                         const SolveBudget& budget = {});
}  // namespace etrace::causality
