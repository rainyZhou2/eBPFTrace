#pragma once

#include <cstddef>
#include <cstdint>
#include <map>
#include <optional>
#include <set>
#include <vector>

namespace etrace::causality {

struct DagNode {
	std::optional<uint64_t> duration;
	std::vector<size_t> prerequisites;
	uint64_t release_ns = 0;
};

struct Path {
	std::optional<uint64_t> duration;
	std::vector<size_t> critical;
	std::vector<std::vector<size_t>> critical_parents;
	std::set<size_t> first_work;
	std::vector<uint64_t> slack_ns;
	std::set<size_t> cyclic_or_downstream;
};

Path critical_path(const std::vector<DagNode>& graph, size_t target, const std::map<size_t, uint64_t>& reductions = {});

}  // namespace etrace::causality
