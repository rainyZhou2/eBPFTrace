#include "causality/engine.h"

#include <algorithm>
#include <map>
#include <ranges>
#include <set>

#include "analysis/critical_path.h"
#include "analysis/probe_plan.h"
#include "analysis/stall.h"
#include "causality/resource_graph.h"
#include "causality/rules.h"
#include "causality/window.h"

namespace etrace::causality {
namespace {

struct Solved {
	v1::Diagnosis diagnosis;
	std::vector<DagNode> graph;
	std::map<EventKey, size_t> positions;
	bool replayable = true;
};

bool complete_wait(const v1::WaitCondition& wait, const std::set<ResourceKey>& proven) {
	if (wait.outcome() != v1::SATISFIED || !wait.has_end()) {
		return false;
	}
	std::set<ResourceKey> required;
	for (const auto& resource : wait.prerequisites()) {
		if (!stable(resource) || !required.insert(key(resource)).second) {
			return false;
		}
	}
	if (required.empty() || !std::ranges::includes(required, proven)) {
		return false;
	}
	switch (wait.mode()) {
		case v1::ALL:
			return required == proven;
		case v1::ANY:
			return proven.size() == 1;
		case v1::QUORUM:
			return wait.has_quorum() && wait.quorum() > 0 && wait.quorum() <= required.size() &&
			       wait.quorum() == proven.size();
		default:
			return false;
	}
}

std::optional<uint64_t> duration(const v1::Event& event, std::set<std::string>& reasons) {
	if (event.has_observation() || event.has_capabilities()) {
		return {};
	}
	if (const auto* finish = end(event)) {
		auto raw_length = elapsed(start(event), *finish);
		if (!raw_length || (event.has_execution() &&
		                    (event.execution().kind() == v1::WORK_KIND_UNSPECIFIED ||
		                     !v1::WorkKind_IsValid(event.execution().kind()) ||
		                     (event.execution().kind() == v1::TARGET_BOUNDARY && *raw_length != 0)))) {
			return {};
		}
		auto a = time_range(start(event));
		auto b = time_range(*finish);
		if (!a || !b) {
			reasons.insert("unbounded_clock_duration");
			return 0;
		}
		if (a->earliest > b->latest) {
			reasons.insert("clock_order_conflict");
			return {};
		}
		if (event.has_wait()) {
			return 0;
		}
		if (a->earliest != a->latest || b->earliest != b->latest) {
			reasons.insert("uncertain_clock_duration");
		}
		return b->earliest > a->latest ? distance(a->latest, b->earliest) : 0;
	}
	if (event.has_wait() || event.has_activity() || event.has_execution() || event.has_gap()) {
		return {};
	}
	return 0;
}

bool complete_predecessors(const v1::Event& event) {
	if (event.has_execution()) {
		return event.execution().predecessors_complete();
	}
	if (event.has_activity()) {
		return event.activity().predecessors_complete();
	}
	return event.has_wait() || event.point_predecessors_complete();
}

void quarantine(v1::DependencyEdge& edge, const char* reason) {
	edge.set_grade(v1::CONFLICT);
	edge.set_reason(reason);
	edge.clear_separation();
}

bool bounded_scope(const v1::WindowInput& input) {
	return !input.tenant().empty() && input.tenant().size() <= 256 && !input.job_id().empty() &&
	       input.job_id().size() <= 256 && input.begin_ns() < input.end_ns() && input.revision() > 0 &&
	       valid(input.target());
}

Solved build(const v1::WindowInput& input, const SolveBudget& budget) {
	Solved result;
	auto& out = result.diagnosis;
	out.set_status("PARTIAL");
	out.set_graph_revision(input.revision());
	out.set_tenant(input.tenant());
	out.set_job_id(input.job_id());
	out.set_clock_quality("unknown");
	*out.mutable_target() = input.target();
	if (!bounded_scope(input)) {
		out.set_status("FAILED");
		out.add_unknown_reasons("invalid_window");
		return result;
	}
	const Window window(input, budget, out);
	std::set<std::string> reasons;
	if (out.coverage().conflicting_ids()) {
		reasons.insert("conflicting_event_ids");
	}
	if (out.coverage().sources_with_gaps()) {
		reasons.insert("coverage_gap");
	}
	if (out.coverage().rejected_events()) {
		reasons.insert("rejected_events");
	}
	auto target = window.events.find(key(input.target()));
	if (target == window.events.end()) {
		out.add_unknown_reasons("target_not_observed");
		if (out.truncated()) {
			out.add_unknown_reasons("budget_exhausted");
		}
		for (const auto& reason : reasons) {
			out.add_unknown_reasons(reason);
		}
		return result;
	}

	std::vector<const v1::Event*> queue{target->second};
	std::set<const v1::Event*> reached{target->second};
	std::set<EventKey> evidence{target->first};
	result.positions.emplace(target->first, 0);
	result.graph.resize(1);
	size_t normalized = 0;
	for (size_t i = 0; i < queue.size(); ++i) {
		const auto& event = *queue[i];
		normalized += time_range(start(event)).has_value() && (!end(event) || time_range(*end(event)));
		auto length = duration(event, reasons);
		auto begin_time = time_range(start(event));
		auto end_time = end(event) ? time_range(*end(event)) : begin_time;
		if (!begin_time || !end_time || begin_time->earliest < input.begin_ns() ||
		    begin_time->latest >= input.end_ns() || end_time->latest > input.end_ns()) {
			reasons.insert("unverified_window_membership");
			length = {};
		}
		result.graph[i].duration = length;
		if (!length || !complete_predecessors(event)) {
			reasons.insert("incomplete_execution_model");
		}
		if (event.has_wait() || (!event.has_execution() && !event.has_activity()) ||
		    (event.has_execution() && event.execution().kind() == v1::TARGET_BOUNDARY && i != 0)) {
			result.replayable = false;
		}
		const int first_edge = out.edges_size();
		std::vector<const v1::Dependency*> bindings;
		for (const auto& binding : event.dependencies()) {
			bindings.push_back(&binding);
		}
		std::ranges::sort(bindings, [](const auto* a, const auto* b) {
			return std::tuple(key(a->prerequisite()), a->relation(), key(a->resource())) <
			       std::tuple(key(b->prerequisite()), b->relation(), key(b->resource()));
		});
		std::set<ResourceKey> proven;
		std::set<size_t> unique_parents;
		for (const auto* binding : bindings) {
			if (static_cast<size_t>(out.edges_size()) >= budget.max_edges) {
				out.set_truncated(true);
				break;
			}
			auto edge = evaluate(window, event, *binding);
			if (edge.grade() == v1::SEMANTIC && event.has_wait() &&
			    !proven.insert(key(binding->resource())).second) {
				quarantine(edge, "ambiguous_wait_binding");
			}
			for (const auto& id : edge.evidence_refs()) {
				evidence.insert(key(id));
			}
			*out.add_edges() = std::move(edge);
		}
		bool wait_complete = !event.has_wait() || complete_wait(event.wait(), proven);
		if (event.has_wait()) {
			for (int n = first_edge; n < out.edges_size(); ++n) {
				const auto& edge = out.edges(n);
				wait_complete &= edge.grade() == v1::SEMANTIC;
			}
			if (!wait_complete) {
				reasons.insert("incomplete_wait_predicate");
			}
		}
		for (int n = first_edge; n < out.edges_size(); ++n) {
			auto& edge = *out.mutable_edges(n);
			if (edge.grade() != v1::SEMANTIC) {
				reasons.insert(edge.reason());
				continue;
			}
			if (!wait_complete) {
				edge.set_grade(v1::OBSERVED);
				edge.set_reason("incomplete_wait_predicate");
				continue;
			}
			auto id = key(edge.prerequisite());
			auto [parent, inserted] = result.positions.emplace(id, queue.size());
			if (inserted) {
				const auto* observation = window.events.at(id);
				reached.insert(observation);
				queue.push_back(observation);
				result.graph.emplace_back();
			}
			unique_parents.insert(parent->second);
		}
		result.graph[i].prerequisites.assign(unique_parents.begin(), unique_parents.end());
	}

	window.collectives.report(out, reached, window.events);
	for (const auto& collective : out.collectives()) {
		if (collective.descriptor_conflict()) {
			reasons.insert("collective_descriptor_conflict");
		}
		if (collective.incomplete() || !collective.missing_ranks().empty()) {
			reasons.insert("incomplete_collective");
		}
	}

	out.set_clock_quality(normalized == queue.size() ? "calibrated" : normalized ? "mixed" : "protocol_only");

	if (out.truncated()) {
		reasons.insert("budget_exhausted");
	}
	auto path = critical_path(result.graph, 0);
	if (!path.cyclic_or_downstream.empty()) {
		reasons.insert("causal_cycle");
		for (auto& edge : *out.mutable_edges()) {
			if (edge.grade() == v1::SEMANTIC &&
			    path.cyclic_or_downstream.contains(result.positions.at(key(edge.prerequisite()))) &&
			    path.cyclic_or_downstream.contains(result.positions.at(key(edge.dependent())))) {
				quarantine(edge, "causal_cycle_or_downstream");
			}
		}
		for (auto& collective : *out.mutable_collectives()) {
			collective.clear_propagation();
		}
	} else if (!path.duration) {
		reasons.insert("duration_overflow");
	} else {
		auto& critical = *out.mutable_critical_path();
		critical.mutable_duration()->set_lower_ns(*path.duration);
		if (reasons.empty()) {
			critical.mutable_duration()->set_upper_ns(*path.duration);
		}
		std::ranges::sort(path.critical,
		                  [&](auto a, auto b) { return key(queue[a]->id()) < key(queue[b]->id()); });
		for (auto node : path.critical) {
			*critical.add_critical_nodes() = queue[node]->id();
			if (result.graph[node].prerequisites.empty() && result.graph[node].duration.value_or(0) > 0) {
				*out.add_root_candidates() = queue[node]->id();
			}
		}
	}
	measure_stalls(out, input, window.events, evidence);
	ResourceGraph rg;
	rg.build(window);
	for (const auto& cycle : rg.detect_cycles()) {
		reasons.insert(cycle.confirmed ? "confirmed_wait_for_cycle" : "candidate_wait_for_cycle");
	}
	if (!reasons.empty()) {
		std::map<std::string_view, const v1::Event*> latest;
		for (const auto& [_, event] : window.events) {
			if (!event->has_capabilities() || event->host_id() != target->second->host_id() ||
			    window.gaps.contains(event->id().source_instance())) {
				continue;
			}
			auto [entry, inserted] = latest.emplace(event->provider(), event);
			if (!inserted && start(*entry->second).has_normalized_ns() &&
			    start(*event).has_normalized_ns() &&
			    start(*event).normalized_ns() > start(*entry->second).normalized_ns()) {
				entry->second = event;
			}
		}
		for (const auto& [_, event] : latest) {
			auto plan = plan_probes(*event, reasons, 1000, 8, 30);
			if (plan.covered_gaps_size() > out.suggested_probe_plan().covered_gaps_size()) {
				*out.mutable_suggested_probe_plan() = std::move(plan);
			}
		}
		if (out.has_suggested_probe_plan()) {
			evidence.insert(key(out.suggested_probe_plan().capability_evidence()));
		}
	}
	for (const auto& id : evidence) {
		const auto& event = *window.events.at(id);
		*out.add_evidence_refs() = event.id();
		auto* node = out.add_nodes();
		*node->mutable_event() = event.id();
		node->set_host(event.host_id());
		node->set_provider(event.provider());
		*node->mutable_begin() = start(event);
		if (auto finish = end(event)) {
			*node->mutable_end() = *finish;
		}
		if (event.has_observation()) {
			node->set_kind(v1::ObservedInterval::Kind_Name(event.observation().kind()));
		} else {
			const auto* field = event.GetDescriptor()->FindFieldByNumber(event.payload_case());
			node->set_kind(std::string(field->name()));
		}
	}
	for (const auto& reason : reasons) {
		out.add_unknown_reasons(reason);
	}
	if (reasons.empty()) {
		out.set_status("COMPLETE");
	}
	if (out.ByteSizeLong() > 8 * 1024 * 1024) {
		out.set_truncated(true);
		out.set_status("PARTIAL");
		out.add_unknown_reasons("result_byte_budget_exhausted");
		out.clear_edges();
		out.clear_nodes();
		out.clear_collectives();
		out.clear_critical_path();
		out.clear_evidence_refs();
		out.clear_root_candidates();
		out.clear_thread_blocked_ns();
		out.clear_peer_gpu_impact_ns();
	}
	return result;
}

}  // namespace

v1::Diagnosis solve(const v1::WindowInput& input, const SolveBudget& budget) {
	return build(input, budget).diagnosis;
}

v1::Simulation simulate(const v1::WindowInput& input, const std::vector<v1::Intervention>& changes, bool calibrated,
                        const SolveBudget& budget) {
	v1::Simulation simulation;
	simulation.set_graph_revision(input.revision());
	simulation.set_status("model_unvalidated");
	if (!calibrated) {
		return simulation;
	}
	const auto result = build(input, budget);
	const auto& diagnosis = result.diagnosis;
	if (diagnosis.status() != "COMPLETE" || !result.replayable) {
		simulation.set_status("incomplete_execution_model");
		return simulation;
	}
	simulation.set_status("invalid_intervention");
	if (changes.empty() || changes.size() > 128) {
		return simulation;
	}
	std::map<size_t, uint64_t> reductions;
	for (const auto& change : changes) {
		auto found = result.positions.find(key(change.event()));
		if (found == result.positions.end() || change.reduction_ns() == 0 ||
		    change.reduction_ns() > result.graph[found->second].duration.value_or(0) ||
		    !reductions.emplace(found->second, change.reduction_ns()).second) {
			return simulation;
		}
	}
	auto replay = critical_path(result.graph, 0, reductions);
	if (replay.duration) {
		simulation.set_status("fixed_dag_prediction");
		simulation.set_benefit_ns(diagnosis.critical_path().duration().upper_ns() - *replay.duration);
	}
	return simulation;
}

}  // namespace etrace::causality
