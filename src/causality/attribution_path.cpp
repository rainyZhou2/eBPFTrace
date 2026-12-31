#include "causality/attribution_path.h"
#include <algorithm>
#include <deque>
#include <map>
#include <set>
#include <tuple>
#include <utility>

#include "causality/attribution_gates.h"
#include "causality/solved.h"
#include "core/causality/facts.h"

namespace etrace::causality {
Attribution attribution_path(const v1::WindowInput& w, const v1::Diagnosis& d, const SolveBudget& budget,
                             const v1::ImpactPath* forward) {
	Attribution out;
	auto block = [&](std::string code) {
		if (std::ranges::find(out.blockers, code) == out.blockers.end())
			out.blockers.push_back(std::move(code));
	};
	if (!valid(w.target()) || key(w.target()) != key(d.target()) || d.job_id() != w.job_id() ||
	    d.tenant() != w.tenant() || w.revision() != d.graph_revision()) {
		block("inconsistent_target_scope");
		return out;
	}
	out.truncated = w.truncated() || d.truncated();
	if (out.truncated)
		block("incomplete_graph");
	if (d.coverage().conflicting_ids()) {
		block("inconsistent_event_binding");
		return out;
	}
	if (static_cast<size_t>(w.events_size()) + d.aggregate_nodes_size() > budget.max_events ||
	    static_cast<size_t>(d.edges_size()) + d.aggregate_edges_size() > budget.max_edges || budget.interrupted()) {
		block("graph_budget");
		out.truncated = true;
		return out;
	}
	std::set<EventKey> observed;
	for (const auto& event : w.events()) {
		if (event.job_id() != w.job_id() || !valid(event.id()) || !observed.insert(key(event.id())).second) {
			block("inconsistent_event_binding");
			return out;
		}
	}
	if (!observed.contains(key(w.target()))) {
		block("missing_target");
		return out;
	}
	using Arc = std::pair<EventKey, EventKey>;
	std::set<Arc> conflicts;
	std::set<std::pair<EventKey, int>> disputed;
	std::map<EventKey, std::vector<size_t>> incoming;
	const detail::AttributionGates gates(w, d, budget);
	if (!gates.limit_reason().empty()) {
		block(gates.limit_reason());
		out.truncated = true;
		return out;
	}
	for (int i = 0; i < d.edges_size(); ++i) {
		const auto& e = d.edges(i);
		auto from = key(e.prerequisite()), to = key(e.dependent());
		if (e.grade() == v1::CONFLICT) {
			conflicts.emplace(from, to);
			disputed.emplace(to, e.relation());
		}
		if (e.grade() == v1::SEMANTIC)
			incoming[to].push_back(i);
	}
	auto verified = [&](const v1::DependencyEdge& e) {
		auto from = key(e.prerequisite()), to = key(e.dependent());
		if (conflicts.contains({from, to}) || disputed.contains({to, e.relation()})) {
			block("conflicting_relation");
			return false;
		}
		if (from == to || !observed.contains(from) || !observed.contains(to) || e.rule().empty() ||
		    !v1::Relation_IsValid(e.relation()) || e.relation() == v1::RELATION_UNSPECIFIED ||
		    e.evidence_refs().empty() || std::ranges::any_of(e.evidence_refs(), [&](const auto& ref) {
			    return !observed.contains(key(ref));
		    })) {
			block("unresolved_edge_evidence");
			return false;
		}
		return true;
	};
	size_t remaining = budget.max_edges;
	auto gate_step = [&](size_t output, std::optional<EventKey> from) {
		if (disputed.contains(
		            {key(d.aggregate_edges(output).dependent().event()), v1::RELATION_COLLECTIVE_GATE})) {
			block("conflicting_relation");
			return false;
		}
		auto witness = gates.verify(output, from);
		if (budget.interrupted() || (witness && witness->inputs.size() >= remaining)) {
			block("path_budget");
			out.truncated = true;
			return false;
		}
		if (!witness) {
			block("unresolved_collective_witness");
			return false;
		}
		remaining -= witness->inputs.size() + 1;
		out.gates.push_back(std::move(*witness));
		return true;
	};
	if (forward) {
		if (forward->refs_size() < 2 || !forward->refs(0).has_event() ||
		    !forward->refs().rbegin()->has_event() ||
		    key(forward->refs().rbegin()->event()) != key(w.target())) {
			block("missing_forward_dependency");
			return out;
		}
		std::set<EventKey> seen;
		std::set<std::string_view> seen_gates;
		for (int i = 0; i < forward->refs_size(); ++i) {
			const auto& ref = forward->refs(i);
			if (!ref.has_event()) {
				if (ref.aggregate_id().empty() || !forward->refs(i + 1).has_event() ||
				    !seen_gates.insert(ref.aggregate_id()).second) {
					block("invalid_collective_path");
					return out;
				}
				const auto& outputs = gates.incoming(key(forward->refs(i + 1).event()));
				auto link = std::ranges::find_if(outputs, [&](auto idx) {
					return d.aggregate_edges(idx).prerequisite().aggregate_id() ==
					       ref.aggregate_id();
				});
				if (link == outputs.end()) {
					block("forward_reverse_disagreement");
					return out;
				}
				if (!gate_step(*link, key(forward->refs(i - 1).event())))
					return out;
				continue;
			}
			if (!seen.insert(key(ref.event())).second) {
				block("cyclic_dependency");
				return out;
			}
			if (!i || forward->refs(i - 1).has_aggregate_id())
				continue;
			if (!remaining || budget.interrupted()) {
				block("path_budget");
				out.truncated = true;
				return out;
			}
			bool found = false;
			for (auto idx : incoming[key(ref.event())]) {
				auto& edge = d.edges(idx);
				if (key(edge.prerequisite()) == key(forward->refs(i - 1).event()) && verified(edge)) {
					out.edges.push_back(idx);
					--remaining;
					found = true;
					break;
				}
			}
			if (!found) {
				block("forward_reverse_disagreement");
				return out;
			}
		}
		return out;
	}
	std::vector<EventKey> queue{key(w.target())};
	std::set<EventKey> seen{queue.front()};
	for (size_t i = 0; i < queue.size(); ++i) {
		for (auto idx : incoming[queue[i]]) {
			if (!remaining || budget.interrupted()) {
				block("path_budget");
				out.truncated = true;
				return out;
			}
			const auto& e = d.edges(idx);
			if (!verified(e))
				continue;
			out.edges.push_back(idx);
			--remaining;
			if (seen.insert(key(e.prerequisite())).second)
				queue.push_back(key(e.prerequisite()));
		}
		for (auto output : gates.incoming(queue[i])) {
			if (!gate_step(output, std::nullopt))
				return out;
			for (auto idx : out.gates.back().inputs) {
				auto member = key(d.aggregate_edges(idx).prerequisite().event());
				if (seen.insert(member).second)
					queue.push_back(member);
			}
		}
	}
	if (!d.wait_cycles().empty())
		block("wait_cycle");
	if (out.edges.empty() && out.gates.empty())
		block("no_semantic_dependency");
	return out;
}

namespace {

using IO = v1::StorageIO;

bool matches_resource_hit(const v1::Event& e, const v1::WindowInput& input, const v1::Identity& resource) {
	if (!stable(resource) || e.has_lifecycle() || e.has_gap() || e.has_capabilities()) {
		return false;
	}
	const auto begin = time_range(start(e));
	const auto finish = end(e) ? time_range(*end(e)) : begin;
	if (!begin || !finish || begin->earliest < input.begin_ns() || finish->latest > input.end_ns() ||
	    begin->earliest > finish->latest) {
		return false;
	}
	if (e.has_topology_binding()) {
		const auto& b = e.topology_binding();
		return key(b.resource_a()) == key(resource) || key(b.resource_b()) == key(resource);
	}
	if (e.has_transfer_segment() && resource.kind() == "rdma_qp") {
		const auto& t = e.transfer_segment();
		return (t.stage() == v1::TransferSegment::LOCAL_POST && key(t.src()) == key(resource)) ||
		       (t.stage() == v1::TransferSegment::REMOTE_VISIBLE && key(t.dst()) == key(resource));
	}
	if (!has_resource(e, resource)) {
		return false;
	}
	if (!e.has_storage_io()) {
		return resource.kind() != "nvme" && resource.kind() != "ssd" && resource.kind() != "storage_target";
	}
	const auto& io = e.storage_io();
	return io.phase() == IO::DEVICE_SERVICE && io.actual_hit() &&
	       (key(io.device()) == key(resource) || key(io.target()) == key(resource));
}

bool has_budget_boundary(const v1::Diagnosis& diagnosis) {
	if (diagnosis.truncated()) {
		return true;
	}
	for (const auto& b : diagnosis.boundaries()) {
		if (b.reason().find("budget") != std::string::npos) {
			return true;
		}
	}
	return false;
}

const v1::Event* event_for_ref(const detail::Solved& solved, const v1::NodeRef& ref) {
	if (!ref.has_event()) {
		return nullptr;
	}
	const auto it = solved.positions.find(key(ref.event()));
	if (it == solved.positions.end() || it->second >= solved.events.size()) {
		return nullptr;
	}
	return solved.events[it->second];
}

std::pair<CrossDomainLinkKind, std::string> classify_transition(const v1::Event* a, const v1::NodeRef& prereq,
                                                                const v1::Event* b, const v1::NodeRef& dep) {
	if (a && a->has_storage_io() && b && b->has_storage_io()) {
		const auto pa = a->storage_io().phase();
		const auto pb = b->storage_io().phase();
		if ((pa == IO::DEVICE_QUEUE || pa == IO::DEVICE_SERVICE || pa == IO::FLUSH_BARRIER) &&
		    (pb == IO::DEVICE_SERVICE || pb == IO::REPLICA_ACK || pb == IO::FLUSH_BARRIER)) {
			return {CrossDomainLinkKind::device_to_request, "storage_target_io"};
		}
		if ((pa == IO::REPLICA_ACK || pa == IO::EC_DECODE) && (pb == IO::COMMIT || pb == IO::EC_DECODE)) {
			return {CrossDomainLinkKind::request_to_commit, "checkpoint_shard"};
		}
		if (pa == IO::COMMIT && pb == IO::CONSUME) {
			return {CrossDomainLinkKind::commit_to_workload, "checkpoint_future"};
		}
	}
	if (a && a->has_storage_io() && b && (b->has_workload_phase() || b->has_wait())) {
		return {CrossDomainLinkKind::commit_to_workload, "checkpoint_join"};
	}
	if (a && a->has_workload_phase() && b && b->has_activity()) {
		return {CrossDomainLinkKind::workload_to_gpu, "execution_scope_stream"};
	}
	if (prereq.has_aggregate_id() || (a && a->has_collective())) {
		if (b && b->has_workload_phase()) {
			return {CrossDomainLinkKind::collective_to_step, "collective_completion_boundary"};
		}
		if (dep.has_aggregate_id() || (b && b->has_collective())) {
			return {CrossDomainLinkKind::rank_to_collective, "collective_group_sequence"};
		}
	}
	if (dep.has_aggregate_id()) {
		return {CrossDomainLinkKind::rank_to_collective, "collective_group_sequence"};
	}
	const bool a_inf = (a && a->has_batch_membership()) ||
	                   (a && a->has_workload_phase() && a->workload_phase().workload_kind() != "training");
	const bool b_inf = (b && b->has_batch_membership()) ||
	                   (b && b->has_workload_phase() && b->workload_phase().workload_kind() != "training");
	if (a_inf || b_inf) {
		return {CrossDomainLinkKind::inference_pipeline, "inference_attempt_unit"};
	}
	return {CrossDomainLinkKind::intra_domain, "verified_causal_edge"};
}

int64_t node_time_ns(const detail::Solved& solved, const v1::NodeRef& ref, bool upper_end) {
	if (const auto* e = event_for_ref(solved, ref)) {
		const auto& stamp = upper_end ? dependency_time(*e, true) : start(*e);
		if (const auto r = time_range(stamp)) {
			return upper_end ? r->latest : r->earliest;
		}
	}
	if (ref.has_aggregate_id()) {
		for (const auto& agg : solved.diagnosis.aggregate_nodes()) {
			if (agg.aggregate_id() != ref.aggregate_id()) {
				continue;
			}
			if (upper_end && agg.has_upper_ready_ns()) {
				return agg.upper_ready_ns();
			}
			if (agg.has_maximum_ready_ns()) {
				return agg.maximum_ready_ns();
			}
		}
	}
	return 0;
}

CrossDomainHop build_hop(const detail::Solved& solved, const v1::NodeRef& prereq, const v1::NodeRef& dep,
                         std::string_view rule_version, const std::vector<std::string>& blockers) {
	const auto* a = event_for_ref(solved, prereq);
	const auto* b = event_for_ref(solved, dep);
	auto [kind, key_kind] = classify_transition(a, prereq, b, dep);
	const int64_t t0 = node_time_ns(solved, prereq, false);
	const int64_t t1 = std::max(t0, node_time_ns(solved, dep, true));

	CrossDomainHop hop;
	hop.prerequisite = prereq;
	hop.dependent = dep;
	hop.link_kind = kind;
	hop.correlation_key_kind = std::move(key_kind);
	hop.rule_version = std::string(rule_version);
	hop.begin_ns = t0;
	hop.end_ns = t1;
	if (prereq.has_event()) {
		hop.evidence_refs.push_back(prereq.event());
	}
	if (dep.has_event() && (!prereq.has_event() || key(dep.event()) != key(prereq.event()))) {
		hop.evidence_refs.push_back(dep.event());
	}
	if (hop.evidence_refs.empty()) {
		for (const auto& agg : solved.diagnosis.aggregate_nodes()) {
			if ((prereq.has_aggregate_id() && agg.aggregate_id() == prereq.aggregate_id()) ||
			    (dep.has_aggregate_id() && agg.aggregate_id() == dep.aggregate_id())) {
				for (const auto& m : agg.members()) {
					if (valid(m.evidence())) {
						hop.evidence_refs.push_back(m.evidence());
					}
				}
			}
		}
	}
	hop.blocker_reasons = blockers;
	return hop;
}

void collect_entity_metadata(const v1::Event& e, AttributionTargetSummary& summary) {
	if (e.has_storage_io()) {
		const auto& io = e.storage_io();
		if (!io.checkpoint_id().empty()) {
			summary.checkpoints.insert(io.checkpoint_id());
		}
		if (!io.device().opaque_id().empty()) {
			summary.devices.insert(io.device().opaque_id());
		}
	}
	if (e.has_workload_phase()) {
		const auto& w = e.workload_phase();
		if (!w.checkpoint_id().empty()) {
			summary.checkpoints.insert(w.checkpoint_id());
		}
		if (w.has_global_step()) {
			summary.steps.insert(w.global_step());
		}
		if (w.has_rank()) {
			summary.ranks.insert(w.rank());
		}
	}
	if (e.has_collective()) {
		const auto& c = e.collective();
		summary.ranks.insert(c.rank());
		if (!c.device().opaque_id().empty()) {
			summary.devices.insert(c.device().opaque_id());
		}
	}
	if (e.has_execution_scope() && !e.execution_scope().device().opaque_id().empty()) {
		summary.devices.insert(e.execution_scope().device().opaque_id());
	}
}

std::optional<v1::DurationBounds> verified_gpu_exposure(const v1::Diagnosis& diagnosis) {
	if (diagnosis.has_peer_gpu_impact_ns() && diagnosis.has_peer_gpu_impact_upper_ns()) {
		v1::DurationBounds bounds;
		bounds.set_lower_ns(diagnosis.peer_gpu_impact_ns());
		bounds.set_upper_ns(diagnosis.peer_gpu_impact_upper_ns());
		return bounds;
	}
	uint64_t lower = 0;
	uint64_t upper = 0;
	bool found = false;
	for (const auto& c : diagnosis.claims()) {
		if (c.kind() != "exposed_wait_ns") {
			continue;
		}
		if (c.state() != "VERIFIED" || !c.has_bounds() || !c.bounds().has_upper_ns()) {
			return std::nullopt;
		}
		if (!add_duration(lower, c.bounds().lower_ns(), lower) ||
		    !add_duration(upper, c.bounds().upper_ns(), upper)) {
			return std::nullopt;
		}
		found = true;
	}
	if (!found) {
		return std::nullopt;
	}
	v1::DurationBounds bounds;
	bounds.set_lower_ns(lower);
	bounds.set_upper_ns(upper);
	return bounds;
}

uint64_t extract_job_attempt(const v1::Event& e) {
	if (e.has_workload_phase()) {
		return e.workload_phase().attempt();
	}
	if (e.has_batch_membership() && !e.batch_membership().members().empty()) {
		return e.batch_membership().members(0).attempt();
	}
	if (e.has_storage_io()) {
		return e.storage_io().attempt();
	}
	if (e.has_collective()) {
		return e.collective().attempt();
	}
	return 0;
}

std::string format_instance(const v1::EventId& id) {
	return id.source_instance() + ":" + std::to_string(id.sequence());
}

v1::NodeRef node_ref_at(const detail::Solved& solved, size_t index) {
	v1::NodeRef ref;
	if (index < solved.events.size()) {
		*ref.mutable_event() = solved.events[index]->id();
	} else {
		const auto agg_idx = static_cast<int>(index - solved.events.size());
		if (agg_idx < solved.diagnosis.aggregate_nodes_size()) {
			ref.set_aggregate_id(solved.diagnosis.aggregate_nodes(agg_idx).aggregate_id());
		}
	}
	return ref;
}

std::string resolve_rule_version(const v1::WindowInput& input) {
	if (!input.solver_policy().rule_version().empty()) {
		return input.solver_policy().rule_version();
	}
	if (!input.manifest().rules().empty()) {
		return input.manifest().rules();
	}
	return "causality-v2";
}

}  // namespace

ForwardAttributionReport trace_forward_attribution(const v1::WindowInput& input, const v1::ImpactFilter& filter,
                                                   const SolveBudget& budget) {
	const auto solved = detail::build(input, budget, nullptr, &filter);
	const auto& diag = solved.diagnosis;

	ForwardAttributionReport report;
	report.status = diag.status();
	report.truncated = has_budget_boundary(diag);
	report.exhaustive = !report.truncated && report.status == "COMPLETE";
	for (const auto& r : diag.unknown_reasons()) {
		report.reasons.push_back(r);
	}
	if (report.status == "FAILED") {
		return report;
	}

	struct HitEntry {
		int64_t begin_ns = 0;
		EventKey id_key;
		v1::EventId id;
	};
	std::vector<HitEntry> hits;
	for (const auto* e : solved.events) {
		if (!matches_resource_hit(*e, input, filter.resource())) {
			continue;
		}
		const auto begin = time_range(start(*e));
		hits.push_back({
		        .begin_ns = begin ? begin->earliest : 0,
		        .id_key = key(e->id()),
		        .id = e->id(),
		});
	}
	std::ranges::sort(hits, [](const HitEntry& lhs, const HitEntry& rhs) {
		return std::tie(lhs.begin_ns, lhs.id_key) < std::tie(rhs.begin_ns, rhs.id_key);
	});
	report.ordered_hits.reserve(hits.size());
	for (auto& h : hits) {
		report.ordered_hits.push_back(std::move(h.id));
	}

	const std::string rule_version = resolve_rule_version(input);
	const auto gpu_bounds = verified_gpu_exposure(diag);

	std::map<AttributionTargetKey, AttributionTargetSummary> merged;
	for (const auto& t : diag.impact_summary().targets()) {
		const auto pos = solved.positions.find(key(t.target()));
		const v1::Event* target_event = (pos != solved.positions.end() && pos->second < solved.events.size())
		                                        ? solved.events[pos->second]
		                                        : nullptr;
		AttributionTargetKey dedup_key{
		        .job_attempt = target_event ? extract_job_attempt(*target_event) : 0,
		        .target_instance = format_instance(t.target()),
		        .resource_generation = filter.resource().generation(),
		};
		auto& dst = merged[dedup_key];
		dst.key = dedup_key;
		dst.target = t.target();
		if (dst.strongest_claim.empty() || dst.strongest_claim < t.strongest_claim()) {
			dst.strongest_claim = t.strongest_claim();
		}
		if (t.strongest_claim() == "L2" && t.has_delay_ns()) {
			dst.delay_bounds = t.delay_ns();
		}
		if (gpu_bounds && (t.strongest_claim() == "L1" || t.strongest_claim() == "L2")) {
			dst.gpu_exposure_bounds = gpu_bounds;
		}
		if (target_event) {
			collect_entity_metadata(*target_event, dst);
		}
		for (const auto& miss : t.missing_evidence()) {
			if (std::ranges::find(dst.blockers, miss) == dst.blockers.end()) {
				dst.blockers.push_back(miss);
			}
		}
		for (const auto& path : t.paths()) {
			std::vector<std::string> path_blockers(path.blockers().begin(), path.blockers().end());
			std::vector<CrossDomainHop> hops;
			for (int i = 0; i < path.refs_size(); ++i) {
				if (const auto* ev = event_for_ref(solved, path.refs(i))) {
					collect_entity_metadata(*ev, dst);
				}
				if (i + 1 < path.refs_size()) {
					hops.push_back(build_hop(solved, path.refs(i), path.refs(i + 1), rule_version,
					                         path_blockers));
				}
			}
			if (path.refs_size() == 1) {
				hops.push_back(
				        build_hop(solved, path.refs(0), path.refs(0), rule_version, path_blockers));
			}
			if (!hops.empty()) {
				dst.paths.push_back(std::move(hops));
			}
		}
	}

	report.targets.reserve(merged.size());
	for (auto& [_, summary] : merged) {
		report.targets.push_back(std::move(summary));
	}
	return report;
}

std::vector<CrossDomainHop> trace_reverse_attribution(const v1::WindowInput& input, const v1::Identity& source_resource,
                                                      const SolveBudget& budget) {
	if (!valid(input.target()) || !stable(source_resource)) {
		return {};
	}
	const auto solved = detail::build(input, budget);
	if (solved.diagnosis.status() == "FAILED" || solved.events.empty()) {
		return {};
	}
	const auto target_it = solved.positions.find(key(input.target()));
	if (target_it == solved.positions.end() || target_it->second != 0) {
		return {};
	}

	const size_t n = solved.graph.size();
	std::vector<bool> reaches_target(n, false);
	std::deque<size_t> q;
	reaches_target[0] = true;
	q.push_back(0);
	while (!q.empty()) {
		const size_t cur = q.front();
		q.pop_front();
		for (const size_t p : solved.graph[cur].prerequisites) {
			if (p < n && !reaches_target[p]) {
				reaches_target[p] = true;
				q.push_back(p);
			}
		}
	}

	std::vector<bool> from_resource(n, false);
	std::vector<std::vector<size_t>> children(n);
	for (size_t i = 0; i < n; ++i) {
		if (i < solved.events.size() && matches_resource_hit(*solved.events[i], input, source_resource) &&
		    reaches_target[i]) {
			from_resource[i] = true;
			q.push_back(i);
		}
		for (const size_t p : solved.graph[i].prerequisites) {
			if (p < n) {
				children[p].push_back(i);
			}
		}
	}
	while (!q.empty()) {
		const size_t cur = q.front();
		q.pop_front();
		for (const size_t c : children[cur]) {
			if (reaches_target[c] && !from_resource[c]) {
				from_resource[c] = true;
				q.push_back(c);
			}
		}
	}
	if (!from_resource[0]) {
		return {};
	}

	std::map<std::pair<EventKey, EventKey>, std::string> edge_rules;
	for (const auto& e : solved.diagnosis.edges()) {
		if (e.grade() == v1::SEMANTIC) {
			edge_rules[{key(e.prerequisite()), key(e.dependent())}] = e.rule();
		}
	}
	const std::string fallback_rule = resolve_rule_version(input);

	std::vector<CrossDomainHop> hops;
	for (size_t child = 0; child < n; ++child) {
		if (!reaches_target[child] || !from_resource[child]) {
			continue;
		}
		for (const size_t parent : solved.graph[child].prerequisites) {
			if (parent >= n || !from_resource[parent]) {
				continue;
			}
			const auto p_ref = node_ref_at(solved, parent);
			const auto c_ref = node_ref_at(solved, child);
			std::string rule = fallback_rule;
			if (p_ref.has_event() && c_ref.has_event()) {
				const auto it = edge_rules.find({key(p_ref.event()), key(c_ref.event())});
				if (it != edge_rules.end() && !it->second.empty()) {
					rule = it->second;
				}
			}
			hops.push_back(build_hop(solved, p_ref, c_ref, rule, {}));
		}
	}
	std::ranges::sort(hops, [](const CrossDomainHop& a, const CrossDomainHop& b) {
		return std::tie(a.begin_ns, a.end_ns, a.correlation_key_kind) <
		       std::tie(b.begin_ns, b.end_ns, b.correlation_key_kind);
	});
	return hops;
}

BidirectionalVerification verify_bidirectional_attribution(const v1::WindowInput& forward_input,
                                                           const v1::ImpactFilter& filter,
                                                           const v1::WindowInput& reverse_input,
                                                           const SolveBudget& budget) {
	if (forward_input.tenant() != reverse_input.tenant() || forward_input.job_id() != reverse_input.job_id() ||
	    forward_input.begin_ns() != reverse_input.begin_ns() || forward_input.end_ns() != reverse_input.end_ns()) {
		return {.status = BidirectionalStatus::scope_mismatch, .reason = "window_scope_or_tenant_mismatch"};
	}
	if (forward_input.revision() != reverse_input.revision() ||
	    (forward_input.input_cutoff_ns() != 0 && reverse_input.input_cutoff_ns() != 0 &&
	     forward_input.input_cutoff_ns() != reverse_input.input_cutoff_ns()) ||
	    (reverse_input.input_cutoff_ns() != 0 && filter.input_cutoff_ns() != 0 &&
	     reverse_input.input_cutoff_ns() != filter.input_cutoff_ns()) ||
	    (reverse_input.has_manifest() && reverse_input.manifest().cutoff_ns() != 0 &&
	     filter.input_cutoff_ns() != 0 && reverse_input.manifest().cutoff_ns() != filter.input_cutoff_ns())) {
		return {.status = BidirectionalStatus::cutoff_mismatch, .reason = "revision_or_cutoff_mismatch"};
	}
	if (!valid(reverse_input.target())) {
		return {.status = BidirectionalStatus::target_boundary_mismatch, .reason = "invalid_reverse_target"};
	}

	const auto forward_solved = detail::build(forward_input, budget, nullptr, &filter);
	const auto reverse_solved = detail::build(reverse_input, budget);
	for (const auto& r : reverse_solved.diagnosis.unknown_reasons()) {
		if (r == "target_not_observed") {
			return {.status = BidirectionalStatus::target_boundary_mismatch,
			        .reason = "reverse_target_not_observed"};
		}
	}
	if (has_budget_boundary(forward_solved.diagnosis) || has_budget_boundary(reverse_solved.diagnosis)) {
		return {.status = BidirectionalStatus::budget_truncated, .reason = "attribution_budget_truncated"};
	}

	bool forward_confirmed = false;
	for (const auto& t : forward_solved.diagnosis.impact_summary().targets()) {
		if (key(t.target()) != key(reverse_input.target()) ||
		    (t.strongest_claim() != "L1" && t.strongest_claim() != "L2")) {
			continue;
		}
		forward_confirmed = true;
		for (const auto& path : t.paths()) {
			const auto check = attribution_path(reverse_input, reverse_solved.diagnosis, budget, &path);
			if (check.truncated) {
				return {.status = BidirectionalStatus::budget_truncated,
				        .reason = "reverse_witness_budget_truncated"};
			}
			if (!check.blockers.empty()) {
				return {.status = BidirectionalStatus::path_diverged, .reason = check.blockers.front()};
			}
		}
	}

	auto reverse_hops = trace_reverse_attribution(reverse_input, filter.resource(), budget);
	const bool reverse_confirmed = !reverse_hops.empty();
	if (forward_confirmed != reverse_confirmed) {
		return {.status = BidirectionalStatus::path_diverged,
		        .reason = forward_confirmed ? "forward_path_missing_in_reverse"
		                                    : "reverse_path_missing_in_forward",
		        .resource_confirmed_in_reverse = reverse_confirmed,
		        .verified_reverse_hops = std::move(reverse_hops)};
	}
	return {.status = BidirectionalStatus::matched,
	        .reason = "",
	        .resource_confirmed_in_reverse = reverse_confirmed,
	        .verified_reverse_hops = std::move(reverse_hops)};
}

std::optional<InferenceLatencyMetrics> summarize_inference_attribution(const v1::WindowInput& input,
                                                                       const SolveBudget& budget) {
	if (!valid(input.target())) {
		return std::nullopt;
	}
	const v1::Event* target_event = nullptr;
	for (const auto& e : input.events()) {
		if (key(e.id()) == key(input.target())) {
			target_event = &e;
			break;
		}
	}
	if (!target_event || !target_event->has_workload_phase()) {
		return std::nullopt;
	}
	const auto& tw = target_event->workload_phase();
	if (tw.workload_kind() != "vllm" && tw.workload_kind() != "sglang") {
		return std::nullopt;
	}

	InferenceLatencyMetrics metrics;
	metrics.unit_key = tw.unit_key();
	metrics.request_attempt = tw.attempt();

	bool attempt_failed = false;
	size_t scanned = 0;
	for (const auto& e : input.events()) {
		if (budget.interrupted() || ++scanned > budget.max_events) {
			metrics.blockers.push_back("budget_exhausted");
			return metrics;
		}
		if (!e.has_workload_phase() || e.job_id() != input.job_id()) {
			continue;
		}
		const auto& w = e.workload_phase();
		if (w.workload_kind() != tw.workload_kind() || w.run_key() != tw.run_key() ||
		    w.unit_key() != tw.unit_key() || w.attempt() != tw.attempt()) {
			continue;
		}
		if (w.result() != v1::SATISFIED) {
			attempt_failed = true;
			continue;
		}
		const auto* finish = end(e);
		if (!finish) {
			continue;
		}
		const auto dur = elapsed(start(e), *finish);
		const auto begin = time_range(start(e));
		const auto end_range = time_range(*finish);
		if (!dur || !begin || !end_range || begin->earliest < input.begin_ns() ||
		    end_range->latest > input.end_ns()) {
			continue;
		}
		const uint64_t duration_ns = *dur;
		if (w.measurement_scope() == "client" && (w.phase() == "TTFT" || w.phase() == "CLIENT_FIRST_TOKEN")) {
			metrics.client_ttft_ns = duration_ns;
		} else if (w.measurement_scope() == "server" && (w.phase() == "TTFT" || w.phase() == "FIRST_TOKEN")) {
			metrics.server_queue_and_exec_ns = duration_ns;
		}
		if ((w.phase() == "TPOT" || w.phase() == "TOKEN_DELIVERED") && w.output_tokens() > 1) {
			metrics.mean_tpot_ns = duration_ns / (w.output_tokens() - 1);
		}
		if ((w.phase() == "KV_VERIFIED_HIT" || (w.phase() == "KV_CONSUME" && w.winner() == "VERIFIED_HIT")) &&
		    w.reused_tokens() > 0) {
			metrics.verified_reused_tokens += w.reused_tokens();
		}
	}
	if (attempt_failed) {
		metrics.client_ttft_ns.reset();
		metrics.server_queue_and_exec_ns.reset();
		metrics.mean_tpot_ns.reset();
		metrics.verified_reused_tokens = 0;
		metrics.blockers.push_back("attempt_not_satisfied");
	}
	return metrics;
}

}  // namespace etrace::causality
