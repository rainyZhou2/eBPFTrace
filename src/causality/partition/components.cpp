#include "causality/partition/components.h"

#include <algorithm>
#include <stdexcept>
#include <utility>

namespace etrace::causality::partition {
namespace {

struct Components {
	std::vector<size_t> component;
	Adjacency members;
};

Components condense(const Adjacency& graph, size_t shards) {
	const size_t n = graph.size();
	Adjacency reverse(n);
	std::vector<bool> seen(n);
	std::vector<size_t> order;
	std::vector<std::pair<size_t, size_t>> stack;
	for (size_t i = 0; i < n; ++i) {
		if (seen[i])
			continue;
		seen[i] = true;
		stack.emplace_back(i, 0);
		while (!stack.empty()) {
			auto& [node, index] = stack.back();
			if (index == graph[node].size()) {
				order.push_back(node);
				stack.pop_back();
				continue;
			}
			const size_t next = graph[node][index++];
			if (node % shards != next % shards)
				continue;
			reverse[next].push_back(node);
			if (!seen[next]) {
				seen[next] = true;
				stack.emplace_back(next, 0);
			}
		}
	}
	Components result;
	result.component.resize(n, n);
	for (auto it = order.rbegin(); it != order.rend(); ++it) {
		if (result.component[*it] != n)
			continue;
		const auto id = result.members.size();
		result.component[*it] = id;
		auto& members = result.members.emplace_back();
		members.push_back(*it);
		for (size_t j = 0; j < members.size(); ++j)
			for (auto previous : reverse[members[j]])
				if (result.component[previous] == n) {
					result.component[previous] = id;
					members.push_back(previous);
				}
	}
	return result;
}

}  // namespace

Adjacency cycles(const Adjacency& graph, size_t shards) {
	if (!shards)
		throw std::invalid_argument("missing resource partition");
	for (const auto& edges : graph)
		for (auto node : edges)
			if (node >= graph.size())
				throw std::invalid_argument("missing resource participant");
	const auto local = condense(graph, shards);
	Adjacency merged(local.members.size());
	for (size_t node = 0; node < graph.size(); ++node)
		for (auto next : graph[node])
			if (local.component[node] != local.component[next])
				merged[local.component[node]].push_back(local.component[next]);
	Adjacency result;
	for (const auto& group : condense(merged, 1).members) {
		const auto node = local.members[group.front()].front();
		if (group.size() == 1 && local.members[group.front()].size() == 1 &&
		    std::ranges::find(graph[node], node) == graph[node].end())
			continue;
		auto& cycle = result.emplace_back();
		for (auto id : group)
			cycle.insert(cycle.end(), local.members[id].begin(), local.members[id].end());
	}
	return result;
}

}  // namespace etrace::causality::partition
