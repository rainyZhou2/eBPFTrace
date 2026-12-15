#include "causality/engine.h"

#include <algorithm>
#include <map>
#include <ranges>
#include <set>

#include "analysis/critical_path.h"
#include "analysis/probe_plan.h"
#include "analysis/stall.h"
#include "causality/discovery.h"
#include "causality/interval_bounds.h"
#include "causality/resource_graph.h"
#include "causality/rules.h"
#include "causality/window.h"

namespace etrace::causality {
namespace {

struct Solved {
	v1::Diagnosis diagnosis;
	std::vector<DagNode> graph;
	std::vector<const v1::Event*> events;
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
	if (event.activity().activity_kind() == "cuda_sync") {
		reasons.insert("unverified_device_prefix");
		return {};
	}
	if (event.activity().activity_kind().ends_with("_error")) {
		reasons.insert("failed_device_operation");
		return {};
	}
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
		if (event.has_wait() || event.activity().activity_kind() == "cuda_api") {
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

	const DependencyIndex index(window);
	auto& queue = result.events;
	queue.push_back(target->second);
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
		if (event.has_replay_resource() && !window.lifecycle_allows(event, event.replay_resource().pool())) {
			reasons.insert("unverified_resource_lifetime");
		}
		if (event.has_wait() || event.activity().activity_kind() == "cuda_api" ||
		    (!event.has_execution() && !event.has_activity()) ||
		    (event.has_execution() && event.execution().kind() == v1::TARGET_BOUNDARY && i != 0)) {
			result.replayable = false;
		}
		const int first_edge = out.edges_size();
		std::vector<const v1::Dependency*> bindings;
		for (const auto& binding : event.dependencies()) {
			bindings.push_back(&binding);
		}
		const auto discovered = index.discover(event, reasons);
		for (const auto& binding : discovered) {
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

	index.append_peer_context(out, evidence, budget.max_edges);
	if (reasons.contains("discovery_budget_exhausted") || reasons.contains("cuda_gate_budget_exhausted")) {
		out.set_truncated(true);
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

	ResourceGraph rg;
	rg.build(window, budget.max_edges - static_cast<size_t>(out.edges_size()));
	if (rg.truncated()) {
		out.set_truncated(true);
	}
	for (const auto& cycle : rg.detect_cycles()) {
		reasons.insert(cycle.confirmed ? "confirmed_wait_for_cycle" : "candidate_wait_for_cycle");
	}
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
		} else if (reasons.size() == 1 && reasons.contains("uncertain_clock_duration")) {
			std::vector<IntervalDagNode> bounds;
			for (size_t i = 0; i < queue.size(); ++i) {
				auto node = event_duration_bounds(*queue[i]);
				bounds.push_back({node, result.graph[i].prerequisites, {}});
			}
			if (const auto bound = propagate_dag_bounds(bounds, 0); bound.upper_ns) {
				critical.mutable_duration()->set_upper_ns(*bound.upper_ns);
			}
		}
		std::ranges::sort(path.critical,
		                  [&](auto a, auto b) { return key(queue[a]->id()) < key(queue[b]->id()); });
		for (auto node : path.critical) {
			*critical.add_critical_nodes() = queue[node]->id();
			const auto& event = *queue[node];
			// The two monotonic stamps can prove local queuing even when the
			// cross-host duration lower bound rounds down to zero.
			const bool local_queue =
			        *path.duration == 0 && result.graph[node].duration &&
			        event.execution().kind() == v1::CPU_RUNNABLE && start(event).domain() == "monotonic" &&
			        elapsed(start(event), event.execution().end()).value_or(0) > 0 &&
			        !window.gaps.contains(event.id().source_instance()) &&
			        std::ranges::any_of(result.graph[node].prerequisites, [&](size_t parent) {
				        return queue[parent]->wait().completion_relation() == v1::SCHED_WAKE;
			        });
			if (path.first_work.contains(node) || local_queue) {
				*out.add_root_candidates() = event.id();
			}
			if (local_queue)
				reasons.insert("unquantified_local_queue");
		}
	}
	measure_stalls(out, input, window.events, evidence);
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
		const auto position = result.positions.find(id);
		if (position != result.positions.end() && position->second < path.slack_ns.size() && reasons.empty()) {
			node->set_slack_ns(path.slack_ns[position->second]);
		}
		if (event.has_execution()) {
			node->set_operation(v1::WorkKind_Name(event.execution().kind()));
		} else if (event.has_activity() && event.activity().activity_kind().size() <= 128) {
			node->set_operation(event.activity().activity_kind());
		} else if (event.has_collective()) {
			node->set_operation(v1::Phase_Name(event.collective().phase()));
		} else if (event.has_transition() && event.transition().reason().size() <= 128) {
			node->set_operation(event.transition().reason());
		}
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

namespace {

v1::Simulation replay(const v1::WindowInput& input, const std::vector<v1::Intervention>& changes,
                      CalibrationCheck calibration, const SolveBudget& budget, bool use_window_measurement) {
	v1::Simulation simulation;
	simulation.set_graph_revision(input.revision());
	simulation.set_status("model_unvalidated");
	if (!calibration.calibrated || (!use_window_measurement && !calibration.observed_baseline_ns)) {
		return simulation;
	}
	const auto result = build(input, budget);
	if (result.diagnosis.status() != "COMPLETE" || !result.replayable) {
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
	simulation.set_status("model_unvalidated");
	std::map<std::pair<std::string_view, ResourceKey>, size_t> pool_index;
	std::vector<ResourcePoolSpec> pools;
	std::vector<SimTask> tasks;
	int64_t earliest = input.end_ns();
	for (size_t i = 0; i < result.events.size(); ++i) {
		const auto& e = *result.events[i];
		earliest = std::min(earliest, e.stamp().normalized_ns());
		auto& task = tasks.emplace_back();
		task.duration_ns = result.graph[i].duration.value();
		task.prerequisites = result.graph[i].prerequisites;
		if (!e.has_replay_resource()) {
			continue;
		}
		const auto& spec = e.replay_resource();
		if (spec.discipline() != v1::ReplayResource::FIFO_PRIORITY || !spec.capacity() ||
		    !has_resource(e, spec.pool()) || e.execution().kind() == v1::TARGET_BOUNDARY) {
			simulation.set_status("unknown_resource_discipline");
			return simulation;
		}
		auto [it, inserted] = pool_index.emplace(std::make_pair(e.host_id(), key(spec.pool())), pools.size());
		if (inserted) {
			pools.push_back({std::to_string(it->second), spec.capacity()});
		} else if (pools[it->second].capacity != spec.capacity()) {
			simulation.set_status("invalid_resource_capacity");
			return simulation;
		}
		task.resource_pool = pools[it->second].name;
		task.priority = spec.priority();
	}
	if (use_window_measurement) {
		const auto finish = end(*result.events.front())->normalized_ns();
		if (finish < earliest) {
			return simulation;
		}
		calibration.observed_baseline_ns = distance(earliest, finish);
	}
	simulation.set_observed_baseline_ns(*calibration.observed_baseline_ns);
	const auto baseline = simulate_discrete_events(tasks, pools, 0);
	if (!baseline.valid) {
		simulation.set_status(baseline.status);
		return simulation;
	}
	simulation.set_predicted_baseline_ns(baseline.makespan_ns);
	if (!validate_baseline_calibration(baseline.makespan_ns, calibration)) {
		return simulation;
	}
	const auto scenario = simulate_discrete_events(tasks, pools, 0, reductions);
	if (!scenario.valid) {
		simulation.set_status(scenario.status);
		return simulation;
	}
	simulation.set_scenario_ns(scenario.makespan_ns);
	if (scenario.makespan_ns > baseline.makespan_ns) {
		simulation.set_status("predicted_regression");
		return simulation;
	}
	simulation.set_status(pools.empty() ? "fixed_dag_prediction" : "resource_constrained_prediction");
	simulation.set_benefit_ns(baseline.makespan_ns - scenario.makespan_ns);
	return simulation;
}

}  // namespace

v1::Simulation simulate(const v1::WindowInput& input, const std::vector<v1::Intervention>& changes,
                        const CalibrationCheck& calibration, const SolveBudget& budget) {
	return replay(input, changes, calibration, budget, false);
}

v1::Simulation simulate(const v1::WindowInput& input, const std::vector<v1::Intervention>& changes, bool calibrated,
                        const SolveBudget& budget) {
	return replay(input, changes, CalibrationCheck{.calibrated = calibrated}, budget, true);
}

}  // namespace etrace::causality
