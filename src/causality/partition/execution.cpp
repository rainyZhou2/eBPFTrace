#include "causality/partition/execution.h"

#include <algorithm>
#include <deque>

#include "analysis/path_witness.h"
#include "causality/partition/collective_reduction.h"
#include "causality/solved.h"
#include "core/causality/facts.h"

namespace etrace::causality::partition {
namespace {

struct Leaf {
	std::vector<size_t> ready;
	size_t cursor = 0;
};

struct Transfer {
	size_t child;
	uint64_t finish;
};

}  // namespace

Path execute(const std::vector<DagNode>& graph, size_t target, std::span<const size_t> owners,
             const SolveBudget& budget, Trial& trial) {
	trial.status = Status::ok;
	trial.processed = trial.boundary_edges = 0;
	auto fail = [&](Status status) {
		trial.status = status;
		return Path{};
	};
	const auto n = graph.size();
	if (!trial.shards || trial.shards > max_shards || owners.size() != n || target >= n ||
	    (n > budget.max_events && n - budget.max_events > budget.max_edges) ||
	    std::ranges::any_of(owners, [&](size_t owner) { return owner >= trial.shards; }))
		return fail(Status::invalid_plan);
	std::vector<Leaf> leaves(trial.shards);
	std::deque<size_t> runnable;
	std::vector<std::vector<size_t>> children(n);
	std::vector<size_t> pending(n), order;
	std::vector<uint64_t> finish(n), weights(n);
	auto enqueue = [&](size_t node) {
		auto& leaf = leaves[owners[node]];
		if (leaf.cursor == leaf.ready.size())
			runnable.push_back(owners[node]);
		leaf.ready.push_back(node);
	};
	size_t remaining = budget.max_edges;
	for (size_t node = 0; node < n; ++node) {
		if (budget.interrupted())
			return fail(Status::interrupted);
		const auto& item = graph[node];
		if (item.prerequisites.size() > remaining)
			return fail(Status::edge_limit);
		remaining -= item.prerequisites.size();
		pending[node] = item.prerequisites.size();
		finish[node] = item.release_ns;
		weights[node] = item.duration.value_or(0);
		if (!pending[node])
			enqueue(node);
		for (auto parent : item.prerequisites) {
			if (parent >= n)
				return fail(Status::invalid_plan);
			children[parent].push_back(node);
		}
	}
	auto receive = [&](const Transfer& transfer) {
		const auto child = transfer.child;
		finish[child] = std::max(finish[child], transfer.finish);
		if (!--pending[child])
			enqueue(child);
	};
	std::vector<Transfer> outgoing;
	while (!runnable.empty()) {
		const auto owner = runnable.front();
		auto& leaf = leaves[owner];
		outgoing.clear();
		// Keep the current node queued while delivering local edges. A leaf can
		// become runnable again after another leaf resolves a boundary.
		while (leaf.cursor < leaf.ready.size()) {
			if (budget.interrupted())
				return fail(Status::interrupted);
			const auto node = leaf.ready[leaf.cursor];
			if (!add_duration(finish[node], weights[node], finish[node]))
				return fail(Status::incomplete);
			order.push_back(node);
			for (auto child : children[node]) {
				if (owners[child] == owner)
					receive({child, finish[node]});
				else
					outgoing.push_back({child, finish[node]});
			}
			++leaf.cursor;
		}
		runnable.pop_front();
		trial.boundary_edges += outgoing.size();
		for (const auto& message : outgoing)
			receive(message);
	}
	trial.processed = order.size();
	if (order.size() != n) {
		Path path;
		for (size_t i = 0; i < n; ++i)
			if (pending[i])
				path.cyclic_or_downstream.insert(i);
		return path;
	}
	return detail::trace_path(graph, target, order, finish, weights);
}

v1::Diagnosis compare(const v1::WindowInput& input, const SolveBudget& budget, Trial& trial) {
	trial.status = Status::ok;
	trial.processed = trial.boundary_edges = 0;
	if (!trial.shards || trial.shards > max_shards) {
		trial.status = Status::invalid_plan;
		return {};
	}
	auto reference = solve(input, budget);
	if (budget.interrupted()) {
		trial.status = Status::interrupted;
		return reference;
	}
	if (reference.truncated() || reference.status() == "FAILED") {
		trial.status = Status::incomplete;
		return reference;
	}
	const auto inventory = partition_inventory(budget.device_sources, budget);
	if (inventory.status != Status::ok || inventory.pages.size() > 1) {
		trial.status = inventory.status == Status::ok ? Status::incomplete : inventory.status;
		return reference;
	}
	for (const auto& node : reference.aggregate_nodes()) {
		trial.status = check_collective(node, budget);
		if (trial.status != Status::ok)
			return reference;
	}
	auto candidate = detail::build(input, budget, nullptr, nullptr, &trial).diagnosis;
	if (budget.interrupted())
		trial.status = Status::interrupted;
	else if (trial.status == Status::ok) {
		auto signature = [](v1::Diagnosis& report) {
			std::sort(report.mutable_wait_cycles()->begin(), report.mutable_wait_cycles()->end(),
			          [](const auto& lhs, const auto& rhs) {
				          return lhs.SerializeAsString() < rhs.SerializeAsString();
			          });
			return report.SerializeAsString();
		};
		auto normalized = reference;
		if (signature(candidate) != signature(normalized))
			trial.status = Status::mismatch;
		else if (!trial.processed)
			trial.status = Status::incomplete;
		else if (trial.publish)
			return candidate;
	}
	return reference;
}

std::string_view describe(Status status) {
	switch (status) {
		case Status::ok:
			return "equivalent";
		case Status::invalid_plan:
			return "invalid_partition_plan";
		case Status::edge_limit:
			return "partition_edge_limit";
		case Status::interrupted:
			return "partition_interrupted";
		case Status::unsupported_gate:
			return "missing_winner_receipt";
		case Status::mismatch:
			return "partition_mismatch";
		case Status::incomplete:
			return "incomplete_partition_comparison";
	}
	return "unknown_partition_status";
}

}  // namespace etrace::causality::partition
