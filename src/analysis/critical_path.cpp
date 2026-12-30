#include "analysis/critical_path.h"

#include <algorithm>

#include "analysis/path_witness.h"
#include "core/causality/facts.h"

namespace etrace::causality {

namespace {
Path compute(const std::vector<DagNode>& graph, size_t target, const std::map<size_t, uint64_t>& reductions,
             detail::PathCache* cache) {
	Path path;
	if (graph.empty() || target >= graph.size()) {
		return path;
	}
	std::vector<std::vector<size_t>> dependents(graph.size());
	std::vector<size_t> pending(graph.size());
	std::vector<size_t> ready;
	std::vector<uint64_t> longest(graph.size());
	std::vector<uint64_t> weights(graph.size());
	for (size_t node = 0; node < graph.size(); ++node) {
		const auto& activity = graph[node];
		longest[node] = activity.release_ns;
		pending[node] = activity.prerequisites.size();
		if (pending[node] == 0) {
			ready.push_back(node);
		}
		for (auto parent : activity.prerequisites) {
			if (parent >= graph.size()) {
				return path;
			}
			dependents[parent].push_back(node);
		}
		auto reduction = reductions.find(node);
		if (reduction != reductions.end() && reduction->second > activity.duration.value_or(0)) {
			return path;
		}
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
	auto witness = detail::trace_path(graph, target, ready, longest, weights);
	if (cache) {
		cache->baseline = graph;
		cache->children = std::move(dependents);
		cache->order = std::move(ready);
		cache->rank.resize(graph.size());
		for (size_t i = 0; i < graph.size(); ++i)
			cache->rank[cache->order[i]] = i;
		cache->finishes = std::move(longest);
		cache->weights = std::move(weights);
	}
	return witness;
}
}  // namespace

Path critical_path(const std::vector<DagNode>& graph, size_t target, const std::map<size_t, uint64_t>& reductions) {
	return compute(graph, target, reductions, nullptr);
}

Path detail::PathCache::refresh(const std::vector<DagNode>& graph, size_t target) {
	auto rebuild = [&] {
		*this = {};
		updated = graph.size();
		return compute(graph, target, {}, this);
	};
	if (target >= graph.size() || baseline.size() != graph.size())
		return rebuild();
	std::set<size_t> frontier;
	for (size_t i = 0; i < graph.size(); ++i) {
		if (graph[i].prerequisites != baseline[i].prerequisites)
			return rebuild();
		if (graph[i].duration != baseline[i].duration || graph[i].release_ns != baseline[i].release_ns)
			frontier.insert(rank[i]);
	}
	updated = 0;
	while (!frontier.empty()) {
		if ((updated + frontier.size()) * 10 > graph.size() * 3)
			return rebuild();
		const auto i = order[*frontier.begin()];
		frontier.erase(frontier.begin());
		++updated;
		const auto& node = graph[i];
		auto start = node.release_ns;
		for (auto parent : node.prerequisites)
			start = std::max(start, finishes[parent]);
		weights[i] = node.duration.value_or(0);
		uint64_t finish = 0;
		if (!add_duration(start, weights[i], finish))
			return rebuild();
		baseline[i] = node;
		if (finish == finishes[i])
			continue;
		finishes[i] = finish;
		for (auto child : children[i])
			frontier.insert(rank[child]);
	}
	return trace_path(graph, target, order, finishes, weights);
}

Path detail::trace_path(const std::vector<DagNode>& graph, size_t target, const std::vector<size_t>& ready,
                        const std::vector<uint64_t>& longest, const std::vector<uint64_t>& weights) {
	Path path;
	path.duration = longest[target];
	path.slack_ns.assign(graph.size(), longest[target]);

	std::vector<uint64_t> latest_finish(graph.size(), longest[target]);
	std::vector<bool> reaches_target(graph.size(), false);
	reaches_target[target] = true;
	for (auto i = ready.rbegin(); i != ready.rend(); ++i) {
		auto node = *i;
		if (!reaches_target[node]) {
			continue;
		}
		const uint64_t latest_start =
		        latest_finish[node] >= weights[node] ? latest_finish[node] - weights[node] : 0;
		path.slack_ns[node] = latest_finish[node] >= longest[node] ? latest_finish[node] - longest[node] : 0;
		for (auto parent : graph[node].prerequisites) {
			if (!reaches_target[parent]) {
				reaches_target[parent] = true;
				latest_finish[parent] = latest_start;
			} else {
				latest_finish[parent] = std::min(latest_finish[parent], latest_start);
			}
		}
	}

	std::vector<bool> critical(graph.size());
	critical[target] = true;
	path.critical_parents.resize(graph.size());
	for (auto i = ready.rbegin(); i != ready.rend(); ++i) {
		if (!critical[*i]) {
			continue;
		}
		path.critical.push_back(*i);
		if (weights[*i] > 0 && weights[*i] + graph[*i].release_ns == longest[*i]) {
			path.first_work.insert(*i);
		}
		for (auto parent : graph[*i].prerequisites) {
			if (longest[parent] == longest[*i] - weights[*i]) {
				critical[parent] = true;
				path.critical_parents[*i].push_back(parent);
			}
		}
	}
	return path;
}

}  // namespace etrace::causality
