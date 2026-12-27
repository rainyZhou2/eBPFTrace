#include "causality/solved.h"

#include <algorithm>
#include <format>
#include <set>

#include "causality/incremental.h"
#include "causality/interval_bounds.h"

namespace etrace::causality {

std::string scenario_key(const std::vector<v1::Intervention>& changes, bool holdout) {
	std::vector<std::string> steps;
	for (const auto& change : changes) {
		if (change.has_speedup_percent()) {
			steps.push_back(std::format("class:{}:{}:{}:{}:{}:{}:{}", change.match_operation().size(),
			                            change.match_operation(), change.match_resource_kind().size(),
			                            change.match_resource_kind(), change.match_resource_id().size(),
			                            change.match_resource_id(),
			                            holdout ? 0 : change.speedup_percent()));
			continue;
		}
		const auto& event = change.event();
		steps.push_back(std::format(
		        "{}:{}:{}:{}:{}:{}", event.source_instance().size(), event.source_instance(), event.sequence(),
		        holdout ? 0 : change.reduction_ns(), change.has_capacity(), change.capacity()));
	}
	std::ranges::sort(steps);
	std::string key;
	for (const auto& step : steps)
		key.append(step).push_back(';');
	return key;
}

namespace {

using Adjustments = std::map<size_t, uint64_t>;
using Pool = std::pair<std::string_view, ResourceKey>;

struct Scenario {
	Adjustments reductions;
	std::map<size_t, size_t> capacities;
};

struct Model {
	std::vector<ResourcePoolSpec> pools;
	std::vector<SimTask> tasks;
	std::vector<uint64_t> node_durations;
	std::vector<uint8_t> node_has_duration;
	std::map<size_t, size_t> pool_of;
	std::optional<IncrementalDag> dag;
	int64_t earliest = INT64_MAX;

	std::string prepare(detail::Solved& result, const v1::WindowInput& input) {
		node_durations.reserve(result.graph.size());
		node_has_duration.reserve(result.graph.size());
		for (const auto& n : result.graph) {
			node_has_duration.push_back(n.duration.has_value() ? 1 : 0);
			node_durations.push_back(n.duration.value_or(0));
		}
		std::map<Pool, size_t> pool_index;
		for (size_t i = 0; i < result.events.size(); ++i) {
			const auto& e = *result.events[i];
			earliest = std::min(earliest, e.stamp().normalized_ns());
			if (!e.has_replay_resource())
				continue;
			const auto& spec = e.replay_resource();
			if (spec.discipline() != v1::ReplayResource::FIFO_PRIORITY || !spec.capacity() ||
			    !has_resource(e, spec.pool()) || e.execution().kind() == v1::TARGET_BOUNDARY)
				return "unknown_resource_discipline";
			auto [it, inserted] = pool_index.emplace(Pool{e.host_id(), key(spec.pool())}, pools.size());
			if (inserted)
				pools.push_back({std::to_string(it->second), spec.capacity()});
			else if (pools[it->second].capacity != spec.capacity())
				return "invalid_resource_capacity";
			pool_of.emplace(i, it->second);
		}
		if (pools.empty()) {
			dag.emplace(std::move(result.graph), 0);
		} else {
			for (const auto& other : input.events()) {
				if (other.has_replay_resource() && !result.positions.contains(key(other.id())) &&
				    pool_index.contains({other.host_id(), key(other.replay_resource().pool())}))
					return "incomplete_resource_pool";
			}
			for (size_t i = 0; i < result.events.size(); ++i) {
				auto& task = tasks.emplace_back();
				task.duration_ns = result.graph[i].duration.value();
				task.prerequisites = std::move(result.graph[i].prerequisites);
				if (auto pool = pool_of.find(i); pool != pool_of.end()) {
					task.resource_pool = pools[pool->second].name;
					task.priority = result.events[i]->replay_resource().priority();
				}
			}
		}
		return {};
	}

	std::optional<uint64_t> run(const Scenario& scenario, const SolveBudget& budget, v1::Simulation& output) {
		if (budget.interrupted())
			return {};
		if (dag) {
			auto duration = dag->replay(scenario.reductions, budget);
			if (!duration)
				output.set_status("invalid_graph");
			return duration;
		}
		auto resources = pools;
		for (auto [pool, capacity] : scenario.capacities)
			resources[pool].capacity = capacity;
		const auto result = simulate_discrete_events(tasks, resources, 0, scenario.reductions);
		if (!result.valid) {
			output.set_status(result.status);
			return {};
		}
		return result.makespan_ns;
	}
};

bool matches(const CalibrationCheck& calibration, const v1::WindowInput& input,
             const std::vector<v1::Intervention>& changes) {
	if (!calibration.calibrated)
		return false;
	if (!calibration.scope)
		return true;
	const auto& scope = *calibration.scope;
	return scope.revision == input.revision() && scope.job_id == input.job_id() && scope.tenant == input.tenant() &&
	       scope.target_source == input.target().source_instance() &&
	       scope.target_sequence == input.target().sequence() &&
	       scope.scenario_key == scenario_key(changes, scope.holdout);
}

std::string_view event_operation_name(const v1::Event& event) {
	if (event.has_activity() && !event.activity().activity_kind().empty()) {
		return event.activity().activity_kind();
	}
	if (event.has_collective() && !event.collective().operation().name().empty()) {
		return event.collective().operation().name();
	}
	if (event.has_execution()) {
		return v1::WorkKind_Name(event.execution().kind());
	}
	return {};
}

bool matches_class(const v1::Event& event, const v1::Intervention& change) {
	if (change.has_match_operation() && !change.match_operation().empty()) {
		if (event_operation_name(event) != change.match_operation()) {
			return false;
		}
	}
	if (change.has_match_resource_kind() && !change.match_resource_kind().empty()) {
		const bool ok = std::ranges::any_of(event.resources(), [&](const auto& r) {
			if (r.kind() != change.match_resource_kind()) {
				return false;
			}
			return !change.has_match_resource_id() || change.match_resource_id().empty() ||
			       r.opaque_id() == change.match_resource_id();
		});
		if (!ok) {
			return false;
		}
	}
	return true;
}

struct Interventions {
	Scenario joint;
	Scenario minimum;
	Scenario maximum;
	std::vector<std::vector<std::pair<size_t, uint64_t>>> matched;
	std::vector<size_t> indices;
	std::set<std::string> assumptions;
	bool sensitivity = false;

	bool parse(const detail::Solved& result, const Model& model, const std::vector<v1::Intervention>& changes) {
		std::set<size_t> seen;
		for (const auto& change : changes) {
			if (change.has_speedup_percent()) {
				const uint32_t pct = change.speedup_percent();
				const bool has_op = change.has_match_operation() && !change.match_operation().empty();
				const bool has_res =
				        change.has_match_resource_kind() && !change.match_resource_kind().empty();
				if (pct == 0 || pct > 100 || (!has_op && !has_res) || change.has_event() ||
				    change.has_capacity() || change.reduction_ns() ||
				    change.has_minimum_reduction_ns() || change.has_maximum_reduction_ns()) {
					return false;
				}
				std::vector<std::pair<size_t, uint64_t>> group;
				for (size_t idx = 0; idx < result.events.size(); ++idx) {
					const auto& event = *result.events[idx];
					if (!matches_class(event, change)) {
						continue;
					}
					const auto upper = event_duration_bounds(event).upper_ns;
					const bool has_dur = idx < model.node_has_duration.size() &&
					                     model.node_has_duration[idx] != 0;
					const uint64_t node_dur = has_dur ? model.node_durations[idx] : 0;
					if (!upper || *upper == 0 || !has_dur || node_dur == 0) {
						continue;
					}
					if (!seen.insert(idx).second) {
						return false;
					}
					const uint64_t cap = std::min(*upper, node_dur);
					const uint64_t red = static_cast<uint64_t>(
					        (static_cast<unsigned __int128>(cap) * pct) / 100u);
					if (red == 0) {
						continue;
					}
					joint.reductions.emplace(idx, red);
					minimum.reductions.emplace(idx, red);
					maximum.reductions.emplace(idx, red);
					group.emplace_back(idx, red);
				}
				if (group.empty()) {
					return false;
				}
				indices.push_back(group.front().first);
				matched.push_back(std::move(group));
				assumptions.insert("class_level_virtual_speedup");
				continue;
			}
			const auto found = result.positions.find(key(change.event()));
			if (found == result.positions.end() || !seen.insert(found->second).second)
				return false;
			const auto index = found->second;
			indices.push_back(index);
			const auto reduction = change.reduction_ns();
			const bool range = change.has_minimum_reduction_ns() || change.has_maximum_reduction_ns();
			if (change.has_capacity()) {
				auto pool = model.pool_of.find(index);
				if (!change.capacity() || reduction || range || pool == model.pool_of.end() ||
				    change.capacity() == model.pools[pool->second].capacity ||
				    !joint.capacities.emplace(pool->second, change.capacity()).second)
					return false;
				matched.emplace_back();
				assumptions.insert("pool_capacity_applies_to_all_member_tasks");
				continue;
			}
			const auto low = change.has_minimum_reduction_ns() ? change.minimum_reduction_ns() : reduction;
			const auto high = change.has_maximum_reduction_ns() ? change.maximum_reduction_ns() : reduction;
			const auto& event = *result.events[index];
			const auto upper = event_duration_bounds(event).upper_ns;
			const bool has_dur =
			        index < model.node_has_duration.size() && model.node_has_duration[index] != 0;
			const uint64_t node_dur = has_dur ? model.node_durations[index] : 0;
			if (!reduction || low > reduction || reduction > high || !upper || !has_dur ||
			    high > std::min(*upper, node_dur))
				return false;
			sensitivity |= range;
			joint.reductions.emplace(index, reduction);
			minimum.reductions.emplace(index, low);
			maximum.reductions.emplace(index, high);
			matched.push_back({{index, reduction}});
			for (const auto& resource : event.resources()) {
				if (!stable(resource))
					continue;
				if (resource.kind() == "cfs_rq_throttle")
					assumptions.insert("fixed_quota_delay_slice");
				if (resource.kind() == "lock")
					assumptions.insert("fixed_lock_service_order");
				if (resource.kind() == "block_request" || resource.kind() == "bio")
					assumptions.insert("fixed_io_service_demand");
			}
		}
		return true;
	}
};

bool effects(Model& model, const Interventions& interventions, const std::vector<v1::Intervention>& changes,
             uint64_t baseline, uint64_t joint, v1::Simulation& output, const SolveBudget& budget) {
	for (size_t i = 0; i < changes.size(); ++i) {
		auto& effect = *output.add_effects();
		if (changes[i].has_event()) {
			*effect.mutable_event() = changes[i].event();
		}
		if (changes.size() == 1) {
			effect.set_standalone_benefit_ns(baseline - joint);
			effect.set_marginal_benefit_ns(baseline - joint);
			continue;
		}
		const auto node = interventions.indices[i];
		Scenario standalone;
		auto rest = interventions.joint;
		if (changes[i].has_capacity()) {
			const auto pool = model.pool_of.at(node);
			standalone.capacities.emplace(pool, changes[i].capacity());
			rest.capacities.erase(pool);
		} else {
			for (auto [idx, red] : interventions.matched[i]) {
				standalone.reductions.emplace(idx, red);
				rest.reductions.erase(idx);
			}
		}
		const auto single = model.run(standalone, budget, output);
		const auto others = model.run(rest, budget, output);
		if (!single || !others)
			return false;
		if (*single <= baseline)
			effect.set_standalone_benefit_ns(baseline - *single);
		if (joint <= *others)
			effect.set_marginal_benefit_ns(*others - joint);
	}
	return true;
}

v1::Simulation replay(const v1::WindowInput& input, const std::vector<v1::Intervention>& changes,
                      CalibrationCheck calibration, const SolveBudget& budget, bool use_window_measurement) {
	v1::Simulation simulation;
	simulation.set_graph_revision(input.revision());
	simulation.set_status("model_unvalidated");
	if (changes.empty() || changes.size() > 128) {
		simulation.set_status("invalid_intervention");
		return simulation;
	}
	if (!matches(calibration, input, changes) || (!use_window_measurement && !calibration.observed_baseline_ns))
		return simulation;
	auto result = detail::build(input, budget);
	const bool externally_calibrated = !use_window_measurement && calibration.scope.has_value();
	const bool bounded_clock_only = externally_calibrated && !result.diagnosis.truncated() &&
	                                result.diagnosis.unknown_reasons_size() == 1 &&
	                                result.diagnosis.unknown_reasons(0) == "uncertain_clock_duration";
	const bool model_complete = (result.diagnosis.status() == "COMPLETE" || bounded_clock_only) &&
	                            (result.replayable || (externally_calibrated && result.calibrated_dag_replayable));
	if (!model_complete) {
		simulation.set_status("incomplete_execution_model");
		return simulation;
	}
	Model model;
	if (auto error = model.prepare(result, input); !error.empty()) {
		simulation.set_status(error);
		return simulation;
	}
	Interventions interventions;
	if (!interventions.parse(result, model, changes)) {
		simulation.set_status("invalid_intervention");
		return simulation;
	}
	if (interventions.sensitivity && !model.dag) {
		simulation.set_status("unsupported_resource_sensitivity");
		return simulation;
	}
	if (use_window_measurement) {
		const auto finish = end(*result.events.front())->normalized_ns();
		if (finish < model.earliest)
			return simulation;
		calibration.observed_baseline_ns = distance(model.earliest, finish);
	}
	simulation.set_observed_baseline_ns(*calibration.observed_baseline_ns);
	const auto baseline = model.run({}, budget, simulation);
	if (!baseline)
		return simulation;
	simulation.set_predicted_baseline_ns(*baseline);
	if (!validate_baseline_calibration(*baseline, calibration))
		return simulation;
	const auto scenario = model.run(interventions.joint, budget, simulation);
	if (!scenario)
		return simulation;
	simulation.set_scenario_ns(*scenario);
	if (*scenario > *baseline) {
		simulation.set_status("predicted_regression");
		return simulation;
	}
	const auto slow = interventions.sensitivity ? model.run(interventions.minimum, budget, simulation) : scenario;
	const auto fast = interventions.sensitivity ? model.run(interventions.maximum, budget, simulation) : scenario;
	if (!slow || !fast || !effects(model, interventions, changes, *baseline, *scenario, simulation, budget)) {
		simulation.clear_effects();
		simulation.clear_scenario_ns();
		return simulation;
	}
	simulation.set_status(model.dag ? "fixed_dag_prediction" : "resource_constrained_prediction");
	simulation.add_assumptions("fixed_dependencies_and_workload");
	if (!model.dag)
		simulation.add_assumptions("non_preemptive_fifo_priority_tie_break");
	if (interventions.sensitivity)
		simulation.add_assumptions("input_sensitivity_not_statistical_confidence");
	if (changes.size() > 1)
		simulation.add_assumptions("effects_are_non_additive_model_contrasts");
	for (const auto& assumption : interventions.assumptions)
		simulation.add_assumptions(assumption);
	if (calibration.scope)
		simulation.set_calibration_scope(calibration.scope->holdout ? "event_duration_holdout_v1"
		                                                            : "diagnosis_revision_interventions_v1");
	else
		simulation.set_calibration_scope(use_window_measurement ? "window_replay_only"
		                                                        : "external_baseline_only");
	simulation.mutable_benefit_bounds()->set_lower_ns(*baseline - *slow);
	simulation.mutable_benefit_bounds()->set_upper_ns(*baseline - *fast);
	simulation.set_benefit_ns(*baseline - *scenario);
	return simulation;
}

v1::Simulation checked_replay(const v1::WindowInput& input, const std::vector<v1::Intervention>& changes,
                              const CalibrationCheck& calibration, const SolveBudget& budget, bool window) {
	auto result = replay(input, changes, calibration, budget, window);
	if (budget.interrupted()) {
		result.Clear();
		result.set_graph_revision(input.revision());
		result.set_status(budget.stop.stop_requested() ? "cancelled" : "deadline_exceeded");
	}
	return result;
}

}  // namespace

v1::Simulation simulate(const v1::WindowInput& input, const std::vector<v1::Intervention>& changes,
                        const CalibrationCheck& calibration, const SolveBudget& budget) {
	return checked_replay(input, changes, calibration, budget, false);
}

v1::Simulation simulate(const v1::WindowInput& input, const std::vector<v1::Intervention>& changes, bool calibrated,
                        const SolveBudget& budget) {
	return checked_replay(input, changes, CalibrationCheck{.calibrated = calibrated}, budget, true);
}

}  // namespace etrace::causality
