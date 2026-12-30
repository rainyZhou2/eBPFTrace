#include "causality/partition/shard.h"

#include <algorithm>
#include "analysis/path_witness.h"
#include "core/causality/facts.h"

namespace etrace::causality::partition {
namespace {

bool valid_size(size_t n, const SolveBudget& budget) {
	return n && n <= 150000 && (n <= budget.max_events || n - budget.max_events <= budget.max_edges);
}
}  // namespace

std::vector<v2::ShardInput> split(const std::vector<DagNode>& graph, std::span<const size_t> owners, size_t shards,
                                  const std::string& snapshot, const SolveBudget& budget) {
	if (!valid_size(graph.size(), budget) || owners.size() != graph.size() || !shards || shards > max_shards)
		return {};
	std::vector<v2::ShardInput> parts(shards);
	for (size_t i = 0; i < shards; ++i) {
		parts[i].set_snapshot_digest(snapshot);
		parts[i].set_shard(i);
	}
	size_t edges = budget.max_edges;
	for (size_t i = 0; i < graph.size(); ++i) {
		const auto& source = graph[i];
		if (budget.interrupted() || owners[i] >= shards || source.prerequisites.size() > edges)
			return {};
		edges -= source.prerequisites.size();
		auto& node = *parts[owners[i]].add_nodes();
		node.set_index(i);
		if (source.duration)
			node.set_duration(*source.duration);
		node.set_release_ns(source.release_ns);
		for (auto parent : source.prerequisites) {
			if (parent >= graph.size())
				return {};
			node.add_prerequisites(parent);
		}
	}
	return parts;
}

v2::ShardResult resolve(const v2::ShardInput& part, size_t nodes, const std::string& plan, const std::string& input,
                        const SolveBudget& budget) {
	if (!valid_size(nodes, budget) || static_cast<size_t>(part.nodes_size()) > nodes || budget.interrupted())
		return {};
	v2::ShardResult result;
	result.set_plan_digest(plan);
	result.set_input_digest(input);
	result.set_shard(part.shard());
	std::vector<int> local(nodes, -1);
	const size_t n = part.nodes_size();
	std::vector<std::vector<size_t>> children(n);
	std::vector<size_t> remaining(n), ready;
	std::vector<uint64_t> finish(n);
	for (size_t i = 0; i < n; ++i) {
		const auto id = part.nodes(i).index();
		if (id >= nodes || local[id] != -1)
			return {};
		local[id] = i;
	}
	size_t edges = budget.max_edges;
	for (size_t i = 0; i < n; ++i) {
		const auto& node = part.nodes(i);
		finish[i] = node.release_ns();
		remaining[i] = node.prerequisites_size();
		if (remaining[i] > edges || budget.interrupted())
			return {};
		edges -= remaining[i];
		if (!remaining[i])
			ready.push_back(i);
		for (auto parent : node.prerequisites()) {
			if (parent >= nodes)
				return {};
			if (local[parent] < 0)
				result.set_boundary_edges(result.boundary_edges() + 1);
			else
				children[local[parent]].push_back(i);
		}
	}
	for (size_t cursor = 0; cursor < ready.size(); ++cursor) {
		const auto i = ready[cursor];
		const auto& node = part.nodes(i);
		if (budget.interrupted() || !add_duration(finish[i], node.duration(), finish[i]))
			return {};
		result.add_resolved(node.index());
		result.add_finishes(finish[i]);
		for (auto child : children[i]) {
			finish[child] = std::max(finish[child], finish[i]);
			if (!--remaining[child])
				ready.push_back(child);
		}
	}
	for (size_t i = 0; i < n; ++i)
		if (remaining[i])
			result.add_pending(part.nodes(i).index());
	return result;
}

Path merge(const std::vector<DagNode>& graph, size_t target, std::span<const size_t> owners,
           const std::vector<v2::ShardResult>& results, const SolveBudget& budget, Trial& trial) {
	trial.status = Status::invalid_plan;
	trial.boundary_edges = trial.processed = 0;
	const auto n = graph.size();
	if (!valid_size(n, budget) || owners.size() != n || target >= n || !trial.shards || trial.shards > max_shards ||
	    results.size() != trial.shards)
		return {};
	enum class State { absent, resolved, pending };
	std::vector<State> state(n);
	std::vector<uint64_t> finish(n), weights(n);
	std::vector<size_t> order, remaining(n), boundaries(trial.shards);
	std::vector<std::vector<size_t>> children(n);
	size_t edges = budget.max_edges;
	for (size_t i = 0; i < n; ++i) {
		if (graph[i].prerequisites.size() > edges || owners[i] >= trial.shards)
			return {};
		edges -= graph[i].prerequisites.size();
		weights[i] = graph[i].duration.value_or(0);
		finish[i] = graph[i].release_ns;
		for (auto parent : graph[i].prerequisites) {
			if (parent >= n)
				return {};
			if (owners[i] != owners[parent])
				++boundaries[owners[i]];
		}
	}
	trial.status = Status::mismatch;
	for (size_t k = 0; k < results.size(); ++k) {
		const auto& result = results[k];
		if (result.shard() != k || result.resolved_size() != result.finishes_size() ||
		    boundaries[k] != result.boundary_edges())
			return {};
		trial.boundary_edges += boundaries[k];
		for (int i = 0; i < result.resolved_size(); ++i) {
			const auto node = result.resolved(i);
			if (node >= n || owners[node] != k || state[node] != State::absent)
				return {};
			for (auto parent : graph[node].prerequisites) {
				if (owners[parent] != k || state[parent] != State::resolved)
					return {};
				finish[node] = std::max(finish[node], finish[parent]);
			}
			if (!add_duration(finish[node], weights[node], finish[node]) ||
			    finish[node] != result.finishes(i))
				return {};
			state[node] = State::resolved;
			order.push_back(node);
		}
		for (auto node : result.pending()) {
			if (node >= n || owners[node] != k || state[node] != State::absent)
				return {};
			state[node] = State::pending;
		}
	}
	const auto local_count = order.size();
	for (size_t i = 0; i < n; ++i) {
		if (state[i] == State::absent)
			return {};
		if (state[i] == State::resolved)
			continue;
		for (auto parent : graph[i].prerequisites) {
			if (state[parent] == State::resolved)
				finish[i] = std::max(finish[i], finish[parent]);
			else {
				++remaining[i];
				children[parent].push_back(i);
			}
		}
		if (!remaining[i])
			order.push_back(i);
	}
	for (size_t cursor = local_count; cursor < order.size(); ++cursor) {
		if (budget.interrupted()) {
			trial.status = Status::interrupted;
			return {};
		}
		const auto node = order[cursor];
		if (!add_duration(finish[node], weights[node], finish[node]))
			return {};
		for (auto child : children[node]) {
			finish[child] = std::max(finish[child], finish[node]);
			if (!--remaining[child])
				order.push_back(child);
		}
	}
	trial.processed = order.size();
	trial.status = budget.interrupted() ? Status::interrupted : Status::ok;
	if (trial.status != Status::ok)
		return {};
	if (order.size() != n) {
		Path path;
		for (size_t i = 0; i < n; ++i)
			if (remaining[i])
				path.cyclic_or_downstream.insert(i);
		return path;
	}
	return detail::trace_path(graph, target, order, finish, weights);
}
}  // namespace etrace::causality::partition
