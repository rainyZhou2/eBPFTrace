#pragma once
#include "causality/engine.h"

namespace etrace::causality {
struct GateWitness {
	size_t node;
	size_t output;
	std::vector<size_t> inputs;
};

struct Attribution {
	std::vector<size_t> edges;
	std::vector<GateWitness> gates;
	std::vector<std::string> blockers;
	bool truncated = false;
};

Attribution attribution_path(const v1::WindowInput&, const v1::Diagnosis&, const SolveBudget&,
                             const v1::ImpactPath* forward = nullptr);
}  // namespace etrace::causality
