#include "causality/attribution_path.h"
#include <algorithm>
#include <map>
#include <set>

#include "causality/attribution_gates.h"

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
}  // namespace etrace::causality
