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
	const auto& kind = resource.kind();
	if (!stable(resource) || resource.scope() != e.host_id())
		return false;
	if (e.has_execution())
		return e.execution().predecessors_complete() && e.execution().kind() == v1::RESOURCE_SERVICE &&
		       (kind == "cpu" || kind == "nic" || kind == "network_queue" || kind == "rdma_qp" ||
		        kind == "gpu" || kind == "gpu_partition" || kind == "block_device");
	return e.has_activity() && e.provider() == "etrace-cupti" && e.activity().predecessors_complete() &&
	       (kind == "gpu" || kind == "gpu_partition") &&
	       (e.activity().activity_kind() == "cuda_kernel" || e.activity().activity_kind() == "cuda_memcpy" ||
	        e.activity().activity_kind() == "cuda_memset");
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
	std::vector<size_t> degree(n);
	std::vector<bool> origins(n), reachable(n);
	std::deque<size_t> ready;
	std::vector<size_t> seeds;
	for (size_t i = 0; i < n; ++i) {
		if (window.stopped())
			return;
		if (i < count && seed(*result.events[i], filter.resource())) {
			seeds.push_back(i);
			if (!incomplete && strong_seed(*result.events[i], window, filter.resource()))
				origins[i] = reachable[i] = true;
		}
		for (auto p : result.graph[i].prerequisites)
			children[p].push_back(i);
		degree[i] = result.graph[i].prerequisites.size();
		if (!degree[i])
			ready.push_back(i);
	}
	if (seeds.empty())
		reasons.insert("resource_not_observed");
	// A failed service can explain the launch of an observed retry, never a data acknowledgement.
	std::set<size_t> retry_triggers;
	bool unresolved_failure = false;
	for (size_t i = 0; i < count; ++i) {
		const auto& failed = *result.events[i];
		const auto& io = failed.storage_io();
		if (io.phase() != v1::StorageIO::DEVICE_SERVICE || io.outcome() == v1::SATISFIED)
			continue;
		if (children[i].empty() || !std::ranges::all_of(children[i], [&](size_t child) {
			    return child < count && result.events[child]->storage_io().has_retry_after() &&
			           key(result.events[child]->storage_io().retry_after()) == key(failed.id());
		    })) {
			unresolved_failure = true;
			continue;
		}
		retry_triggers.insert(i);
		if (!incomplete && seed(failed, filter.resource()) && window.contains_interval(failed) &&
		    window.lifecycle_allows(failed, filter.resource()))
			origins[i] = reachable[i] = true;
	}
	if (!unresolved_failure && !retry_triggers.empty())
		reasons.erase("failed_storage_attempt");
	while (!ready.empty()) {
		if (budget.interrupted()) {
			interrupt_report(out, budget);
			return;
		}
		auto i = ready.front();
		ready.pop_front();
		for (auto child : children[i]) {
			if (reachable[i])
				reachable[child] = true;
			if (!--degree[child])
				ready.push_back(child);
		}
	}
	std::set<size_t> consumed;
	std::set<std::string> topology;
	size_t bytes = 0;
	size_t work = budget.max_edges;
	size_t assessments = budget.max_edges;
	auto emit = [&](size_t target, bool dependency) {
		if (window.stopped())
			return;
		v1::ImpactTarget match;
		*match.mutable_target() = result.events[target]->id();
		auto trace = [&](const std::vector<size_t>& path) {
			v1::ImpactTarget one;
			one.set_strongest_claim(dependency ? "L1" : "L0");
			if (dependency && retry_triggers.contains(path.back())) {
				one.add_missing_evidence("failed_attempt_trigger_only");
				*one.add_contradicting_refs() = result.events[path.back()]->id();
			} else if (dependency && reasons.empty() && !out.truncated()) {
				const auto& source = *result.events[path.back()];
				const auto& controls = source.has_storage_io() ? source.storage_io().controls()
				                                               : source.delay_controls();
				auto charge = [&](size_t amount) {
					if (amount > assessments)
						return false;
					assessments -= amount;
					return true;
				};
				const auto& resource =
				        source.has_storage_io() && filter.resource().kind() != "storage_target"
				                ? source.storage_io().device()
				                : filter.resource();
				if (!controls.context_digest().empty() &&
				    (!charge(window.events_for_resource(key(resource)).size()) ||
				     (!controls.has_before() && !charge(window.events.size())) ||
				     !std::ranges::all_of(path, [&](auto node) {
					     if (node < count && result.events[node]->has_replay_resource() &&
					         !charge(window
					                         .events_for_resource(key(
					                                 result.events[node]->replay_resource().pool()))
					                         .size()))
						     return false;
					     return charge(result.graph[node].prerequisites.size());
				     }))) {
					mark_boundary(out, source.id(), "impact_control_budget");
					one.add_missing_evidence("impact_control_budget");
				} else {
					assess_delay(result, window, path, one);
					if (std::ranges::find(one.missing_evidence(), "control_cohort_budget") !=
					    one.missing_evidence().end())
						mark_boundary(out, source.id(), "impact_control_budget");
				}
			} else
				one.add_missing_evidence(dependency ? "incomplete_impact_graph"
				                                    : "verified_dependency");
			auto& branch = *match.add_paths();
			std::set<EventKey> competitors;
			auto competitor = [&](const v1::EventId& id) {
				if (competitors.contains(key(id)))
					return;
				if (competitors.size() >= 64) {
					mark_boundary(out, result.events[target]->id(), "impact_competitor_budget");
					return;
				}
				competitors.insert(key(id));
				*branch.add_competing_refs() = id;
			};
			for (auto it = path.rbegin(); it != path.rend(); ++it) {
				if (window.stopped())
					return;
				auto& ref = *branch.add_refs();
				if (*it < count)
					*ref.mutable_event() = result.events[*it]->id();
				else
					ref.set_aggregate_id(
					        out.aggregate_nodes(static_cast<int>(*it - count)).aggregate_id());
				if (it + 1 == path.rend())
					continue;
				const auto next_node = *(it + 1);
				for (auto other : result.graph[next_node].prerequisites) {
					if (!window.scan_candidates())
						return;
					if (other == *it || other >= count)
						continue;
					competitor(result.events[other]->id());
					if (out.truncated())
						break;
				}
				if (next_node < count) {
					const auto& child = *result.events[next_node];
					const auto& gate = child.has_wait() ? child.wait().replay_gate()
					                                    : child.storage_io().replay_gate();
					for (const auto& candidate : gate.candidates()) {
						if (!window.scan_candidates())
							return;
						auto* e = window.find_event(key(candidate));
						if (e && (*it >= count || e != result.events[*it]))
							competitor(e->id());
					}
				}
			}
			*branch.mutable_blockers() = one.missing_evidence();
			*branch.mutable_control_refs() = one.control_refs();
			if (one.has_delay_ns())
				*branch.mutable_delay_ns() = one.delay_ns();
			for (auto& ref : one.contradicting_refs())
				*match.add_contradicting_refs() = ref;
			if (match.strongest_claim() < one.strongest_claim()) {
				match.set_strongest_claim(one.strongest_claim());
				*match.mutable_witness_refs() = branch.refs();
				*match.mutable_control_refs() = one.control_refs();
				*match.mutable_missing_evidence() = one.missing_evidence();
				if (one.has_delay_ns())
					*match.mutable_delay_ns() = one.delay_ns();
			}
			consumed.insert(path.back());
			const auto& source = *result.events[path.back()];
			const auto& snapshot = source.has_topology_binding() ? source.topology_binding().snapshot_id()
			                                                     : source.storage_io().snapshot_ref();
			if (!snapshot.empty())
				topology.insert(snapshot);
		};
		std::vector<size_t> path{target}, next{0};
		if (!dependency) {
			trace(path);
			if (result.events[target]->has_topology_binding())
				match.set_redundancy(window.redundancy(result.events[target]->topology_binding()));
		}
		while (dependency && !path.empty()) {
			if (window.stopped())
				return;
			const auto node = path.back();
			if (!next.back() && node != target && origins[node]) {
				if (static_cast<size_t>(match.paths_size()) >= budget.max_branches) {
					mark_boundary(out, result.events[target]->id(), "impact_branch_budget");
					break;
				}
				trace(path);
			}
			const auto& parents = result.graph[node].prerequisites;
			if (next.back() == parents.size()) {
				path.pop_back();
				next.pop_back();
				continue;
			}
			if (!work || path.size() >= kPathLimit) {
				mark_boundary(out, result.events[target]->id(), "impact_path_budget");
				break;
			}
			--work;
			if (!window.scan_candidates())
				return;
			auto parent = parents[next.back()++];
			if (reachable[parent]) {
				path.push_back(parent);
				next.push_back(0);
			}
		}
		if (match.paths().empty())
			return;
		if (match.strongest_claim() == "L2")
			match.add_next_steps("validate_independent_intervention");
		else
			match.add_next_steps(dependency ? "collect_matched_controls_and_alternatives"
			                                : "verify_actual_resource_use");
		bytes += match.ByteSizeLong() + 8;
		if (static_cast<size_t>(summary.targets_size()) >= kTargetLimit ||
		    bytes > budget.max_result_bytes / 2) {
			mark_boundary(out, result.events[target]->id(), "impact_target_budget");
			return;
		}
		if (!window.stopped() && window.admit_witness(v1::ImpactSummary::kTargetsFieldNumber, match))
			*summary.add_targets() = std::move(match);
	};
	for (size_t i = 0; i < count; ++i) {
		if (window.stopped())
			return;
		if (degree[i])
			reasons.insert("cyclic_dependency");
		else if (reachable[i] && impact_target(*result.events[i]) &&
		         std::ranges::any_of(result.graph[i].prerequisites, [&](auto p) { return reachable[p]; }))
			emit(i, true);
	}
	if (filter.include_exposures())
		for (auto i : seeds) {
			if (window.stopped())
				return;
			if (!consumed.contains(i))
				emit(i, false);
		}
	for (auto& ref : topology)
		summary.add_topology_refs(ref);
	if (out.truncated() || !reasons.empty())
		for (auto& t : *summary.mutable_targets()) {
			if (t.has_delay_ns()) {
				t.clear_delay_ns();
				t.set_strongest_claim("L1");
				t.add_missing_evidence("incomplete_impact_graph");
				t.clear_next_steps();
				t.add_next_steps("complete_impact_graph");
			}
			for (auto& path : *t.mutable_paths())
				path.clear_delay_ns();
		}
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
