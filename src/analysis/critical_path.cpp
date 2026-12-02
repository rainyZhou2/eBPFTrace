#include "analysis/critical_path.h"

#include <algorithm>

#include "core/causality/facts.h"

namespace etrace::causality {

Path critical_path(const std::vector<DagNode>& graph, size_t target, const std::map<size_t, uint64_t>& reductions) {
	Path path;
	std::vector<std::vector<size_t>> dependents(graph.size());
	std::vector<size_t> pending(graph.size());
	std::vector<size_t> ready;
	std::vector<uint64_t> longest(graph.size());
	std::vector<uint64_t> weights(graph.size());
	for (size_t node = 0; node < graph.size(); ++node) {
		const auto& activity = graph[node];
		pending[node] = activity.prerequisites.size();
		if (pending[node] == 0) {
			ready.push_back(node);
		}
		for (auto parent : activity.prerequisites) {
			dependents[parent].push_back(node);
		}
		auto reduction = reductions.find(node);
		weights[node] = activity.duration.value_or(0) - (reduction == reductions.end() ? 0 : reduction->second);
	}
	for (size_t i = 0; i < ready.size(); ++i) {
		auto node = ready[i];
		if (!add_duration(longest[node], weights[node], longest[node])) {
			return path;
		}
		for (auto child : dependents[node]) {
			longest[child] = std::max(longest[child], longest[node]);
			if (--pending[child] == 0) {
				ready.push_back(child);
			}
		}
	}
	if (ready.size() != graph.size()) {
		for (size_t i = 0; i < pending.size(); ++i) {
			if (pending[i] != 0) {
				path.cyclic_or_downstream.insert(i);
			}
		}
		return path;
	}
	path.duration = longest[target];
	std::vector<bool> critical(graph.size());
	critical[target] = true;
	for (auto i = ready.rbegin(); i != ready.rend(); ++i) {
		if (!critical[*i]) {
			continue;
		}
		path.critical.push_back(*i);
		for (auto parent : graph[*i].prerequisites) {
			if (longest[parent] == longest[*i] - weights[*i]) {
				critical[parent] = true;
			}
		}
	}
	return path;
}

}  // namespace etrace::causality
