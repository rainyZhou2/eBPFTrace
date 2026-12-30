#pragma once

#include "analysis/critical_path.h"

namespace etrace::causality::detail {

struct PathCache {
	std::vector<DagNode> baseline;
	std::vector<std::vector<size_t>> children;
	std::vector<size_t> order, rank;
	std::vector<uint64_t> finishes, weights;
	size_t updated = 0;

	Path refresh(const std::vector<DagNode>& graph, size_t target);
};

Path trace_path(const std::vector<DagNode>& graph, size_t target, const std::vector<size_t>& order,
                const std::vector<uint64_t>& finishes, const std::vector<uint64_t>& weights);

}  // namespace etrace::causality::detail
