#pragma once

#include <map>
#include <string>
#include "analysis/critical_path.h"
#include "causality/engine.h"

namespace etrace::causality::partition {
struct Frontier {
	std::map<std::string, uint64_t> finishes;
	size_t reused = 0;

	Path propagate(const std::vector<DagNode>&, size_t target, const std::vector<std::string>& evidence,
	               const SolveBudget&);
};
}  // namespace etrace::causality::partition
