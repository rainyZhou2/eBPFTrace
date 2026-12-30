#include "causality/partition/frontier.h"
#include <algorithm>
#include <format>
#include "analysis/path_witness.h"
#include "core/causality/facts.h"
#include "platform/digest.h"
#include "platform/hex.h"

namespace etrace::causality::partition {
Path Frontier::propagate(const std::vector<DagNode>& graph, size_t target, const std::vector<std::string>& evidence,
                         const SolveBudget& budget) {
	auto previous = std::move(finishes);
	finishes.clear();
	reused = 0;
	const auto n = graph.size();
	if (n != evidence.size() || n > 4096 || target >= n || budget.interrupted())
		return {};
	std::vector<std::string> keys(n);
	std::vector<std::vector<size_t>> children(n);
	std::vector<size_t> pending(n), order;
	std::vector<uint64_t> times(n), weights(n);
	size_t edges = 0;
	for (size_t i = 0; i < n; ++i) {
		const auto& node = graph[i];
		if (!node.duration || !is_lower_hex(evidence[i], 64) || budget.interrupted())
			return {};
		weights[i] = *node.duration;
		std::string proof = std::format("{}/{}/{}/", evidence[i], weights[i], node.release_ns);
		for (auto parent : node.prerequisites) {
			if (parent >= n || ++edges > budget.max_edges)
				return {};
			children[parent].push_back(i);
			proof += evidence[parent];
		}
		keys[i] = sha256_hex(proof);
		pending[i] = node.prerequisites.size();
		if (!pending[i])
			order.push_back(i);
	}
	std::vector<bool> stable(n);
	size_t hits = 0;
	for (size_t cursor = 0; cursor < order.size(); ++cursor) {
		if (budget.interrupted())
			return {};
		const auto i = order[cursor];
		const auto& node = graph[i];
		const auto prior = previous.find(keys[i]);
		if (prior != previous.end() &&
		    std::ranges::all_of(node.prerequisites, [&](size_t parent) { return stable[parent]; })) {
			times[i] = prior->second;
			++hits;
		} else {
			uint64_t start = node.release_ns;
			for (auto parent : node.prerequisites)
				start = std::max(start, times[parent]);
			if (!add_duration(start, weights[i], times[i]))
				return {};
		}
		stable[i] = prior != previous.end() && times[i] == prior->second;
		for (auto child : children[i])
			if (!--pending[child])
				order.push_back(child);
	}
	if (order.size() != n)
		return {};
	if (hits && (n - hits) * 10 > n * 3) {
		hits = 0;
		for (auto i : order) {
			if (budget.interrupted())
				return {};
			uint64_t start = graph[i].release_ns;
			for (auto parent : graph[i].prerequisites)
				start = std::max(start, times[parent]);
			if (!add_duration(start, weights[i], times[i]))
				return {};
		}
	}
	std::map<std::string, uint64_t> next;
	for (size_t i = 0; i < n; ++i)
		if (!next.emplace(keys[i], times[i]).second)
			return {};
	auto result = detail::trace_path(graph, target, order, times, weights);
	finishes = std::move(next);
	reused = hits;
	return result;
}
}  // namespace etrace::causality::partition
