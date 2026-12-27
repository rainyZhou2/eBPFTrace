#include "causality/impact.h"
#include "causality/impact_delay.h"

#include <algorithm>
#include <deque>

#include "causality/solved.h"

namespace etrace::causality {
namespace detail {
namespace {
constexpr size_t kTargetLimit = 512;
constexpr size_t kPathLimit = 64;

bool seed(const v1::Event& e, const v1::Identity& resource) {
	if (e.has_topology_binding()) {
		auto& binding = e.topology_binding();
		return key(binding.resource_a()) == key(resource) || key(binding.resource_b()) == key(resource);
	}
	if (e.has_transfer_segment() && resource.kind() == "rdma_qp") {
		const auto& t = e.transfer_segment();
		return (t.stage() == v1::TransferSegment::LOCAL_POST && key(t.src()) == key(resource)) ||
		       (t.stage() == v1::TransferSegment::REMOTE_VISIBLE && key(t.dst()) == key(resource));
	}
	if (!has_resource(e, resource) || e.has_lifecycle() || e.has_gap() || e.has_capabilities())
		return false;
	if (!e.has_storage_io())
		return resource.kind() != "nvme" && resource.kind() != "ssd" && resource.kind() != "storage_target";
	const auto& io = e.storage_io();
	return io.phase() == v1::StorageIO::DEVICE_SERVICE &&
	       (key(io.device()) == key(resource) || key(io.target()) == key(resource));
}

bool strong_seed(const v1::Event& e, const Window& window, const v1::Identity& resource) {
	if (!window.contains_interval(e) || !window.lifecycle_allows(e, resource))
		return false;
	if (e.has_storage_io())
		return window.topology.check(e) == TopologyStatus::verified && e.storage_io().actual_hit() &&
		       e.storage_io().outcome() == v1::SATISFIED;
	if (e.has_transfer_segment())
		return e.transfer_segment().outcome() == v1::SATISFIED &&
		       (key(e.transfer_segment().src()) == key(resource) ||
		        key(e.transfer_segment().dst()) == key(resource));
	return false;
}
}  // namespace

bool impact_target(const v1::Event& e) {
	return e.has_wait() || (e.has_execution() && e.execution().kind() == v1::TARGET_BOUNDARY) ||
	       (e.has_workload_phase() && e.workload_phase().result() == v1::SATISFIED) ||
	       e.storage_io().phase() == v1::StorageIO::CONSUME ||
	       e.transfer_segment().stage() == v1::TransferSegment::REMOTE_CONSUME ||
	       e.collective().phase() == v1::DEVICE_COMPLETE;
}

void finish_impact(Solved& result, const Window& window, const v1::ImpactFilter& filter, std::set<std::string>& reasons,
                   const SolveBudget& budget) {
	auto& out = result.diagnosis;
	auto& summary = *out.mutable_impact_summary();
	*summary.mutable_filter() = filter;
	const auto n = result.graph.size(), count = result.events.size();
	const bool incomplete = out.truncated() || window.incomplete_index || !window.gaps.empty() ||
	                        out.coverage().conflicting_ids() || out.coverage().rejected_events();
	std::vector<std::vector<size_t>> children(n);
	std::vector<size_t> degree(n), parent(n, n);
	std::deque<size_t> ready;
	std::vector<size_t> seeds;
	for (size_t i = 0; i < n; ++i) {
		if (i < count && seed(*result.events[i], filter.resource())) {
			seeds.push_back(i);
			if (!incomplete && strong_seed(*result.events[i], window, filter.resource()))
				parent[i] = i;
		}
		for (auto p : result.graph[i].prerequisites)
			children[p].push_back(i);
		degree[i] = result.graph[i].prerequisites.size();
		if (!degree[i])
			ready.push_back(i);
	}
	if (seeds.empty())
		reasons.insert("resource_not_observed");
	while (!ready.empty()) {
		if (budget.interrupted()) {
			interrupt_report(out, budget);
			return;
		}
		auto i = ready.front();
		ready.pop_front();
		for (auto child : children[i]) {
			if (parent[i] != n && parent[child] == n)
				parent[child] = i;
			if (!--degree[child])
				ready.push_back(child);
		}
	}
	std::set<size_t> consumed;
	std::set<std::string> topology;
	size_t bytes = 0;
	auto emit = [&](size_t target, bool dependency) {
		std::vector<size_t> path{target};
		while (dependency && parent[path.back()] != path.back()) {
			if (path.size() >= kPathLimit) {
				mark_boundary(out, result.events[target]->id(), "impact_path_budget");
				return;
			}
			path.push_back(parent[path.back()]);
		}
		v1::ImpactTarget match;
		*match.mutable_target() = result.events[target]->id();
		match.set_strongest_claim(dependency ? "L1" : "L0");
		if (dependency && reasons.empty() && !out.truncated())
			assess_delay(result, window, path, match);
		else
			match.add_missing_evidence(dependency ? "incomplete_impact_graph" : "verified_dependency");
		for (auto it = path.rbegin(); it != path.rend(); ++it) {
			auto* ref = match.add_witness_refs();
			if (*it < count)
				*ref->mutable_event() = result.events[*it]->id();
			else
				ref->set_aggregate_id(
				        out.aggregate_nodes(static_cast<int>(*it - count)).aggregate_id());
		}
		bytes += match.ByteSizeLong() + 8;
		if (static_cast<size_t>(summary.targets_size()) >= kTargetLimit ||
		    bytes > budget.max_result_bytes / 2) {
			mark_boundary(out, result.events[target]->id(), "impact_target_budget");
			return;
		}
		consumed.insert(path.back());
		const auto& source = *result.events[path.back()];
		const auto& snapshot = source.has_topology_binding() ? source.topology_binding().snapshot_id()
		                                                     : source.storage_io().snapshot_ref();
		if (!snapshot.empty())
			topology.insert(snapshot);
		*summary.add_targets() = std::move(match);
	};
	for (size_t i = 0; i < count; ++i) {
		if (degree[i])
			reasons.insert("cyclic_dependency");
		else if (parent[i] != n && parent[i] != i && impact_target(*result.events[i]))
			emit(i, true);
	}
	if (filter.include_exposures())
		for (auto i : seeds)
			if (!consumed.contains(i))
				emit(i, false);
	for (auto& ref : topology)
		summary.add_topology_refs(ref);
	out.clear_edges();
	out.clear_aggregate_edges();
	out.clear_aggregate_nodes();
	if (incomplete)
		reasons.insert("incomplete_resource_window");
	if (summary.targets().empty())
		reasons.insert("no_verified_downstream_target");
	for (auto& reason : reasons)
		out.add_unknown_reasons(reason);
	out.set_status(out.truncated() || !reasons.empty() ? "PARTIAL" : "COMPLETE");
}
}  // namespace detail
v1::Diagnosis solve_impact(const v1::WindowInput& input, const v1::ImpactFilter& filter, const SolveBudget& budget) {
	return detail::build(input, budget, nullptr, &filter).diagnosis;
}
}  // namespace etrace::causality
