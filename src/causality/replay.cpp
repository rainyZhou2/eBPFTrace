#include "causality/replay.h"
#include "causality/replay_evidence.h"

#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/io/zero_copy_stream_impl_lite.h>

#include <algorithm>
#include <format>
#include <map>
#include <set>

#include "causality/incremental.h"
#include "causality/interval_bounds.h"
#include "causality/solved.h"
#include "platform/digest.h"

namespace etrace::causality {

bool valid_intervention(const v1::Intervention& change) {
	const bool range = change.has_minimum_reduction_ns() || change.has_maximum_reduction_ns();
	if (change.has_speedup_percent()) {
		const auto bounded = [](std::string_view value) { return !value.empty() && value.size() <= 256; };
		return change.speedup_percent() > 0 && change.speedup_percent() <= 100 && !change.has_event() &&
		       !change.has_capacity() && !change.reduction_ns() && !range &&
		       (change.has_match_operation() || change.has_match_resource_kind()) &&
		       (!change.has_match_operation() || bounded(change.match_operation())) &&
		       (!change.has_match_resource_kind() || bounded(change.match_resource_kind())) &&
		       (!change.has_match_resource_id() ||
		        (change.has_match_resource_kind() && bounded(change.match_resource_id())));
	}
	if (!valid(change.event()) || change.has_match_operation() || change.has_match_resource_kind() ||
	    change.has_match_resource_id())
		return false;
	if (change.has_capacity())
		return change.capacity() > 0 && !change.reduction_ns() && !range;
	return change.reduction_ns() && change.minimum_reduction_ns() <= change.reduction_ns() &&
	       (!change.has_maximum_reduction_ns() || change.maximum_reduction_ns() >= change.reduction_ns());
}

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
		if (change.has_minimum_reduction_ns())
			steps.back().append(std::format(":min:{}", change.minimum_reduction_ns()));
		if (change.has_maximum_reduction_ns())
			steps.back().append(std::format(":max:{}", change.maximum_reduction_ns()));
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
	auto operator<=>(const Scenario&) const = default;
};

std::string deterministic_policy_digest(const v1::SolverPolicy& policy) {
	std::string bytes;
	{
		google::protobuf::io::StringOutputStream output(&bytes);
		google::protobuf::io::CodedOutputStream wire(&output);
		wire.SetSerializationDeterministic(true);
		(void)policy.SerializeToCodedStream(&wire);
	}
	return sha256_hex(bytes);
}

struct Model {
	std::vector<ResourcePoolSpec> pools;
	std::vector<SimTask> tasks;
	std::vector<uint64_t> node_durations;
	std::vector<uint8_t> node_has_duration;
	std::map<size_t, size_t> pool_of;
	std::optional<IncrementalDag> dag;
	int64_t earliest = INT64_MAX;
	std::map<size_t, uint64_t> deadlines;
	std::map<size_t, uint64_t> queued_starts;

	std::string prepare(detail::Solved& result, const v1::WindowInput& input, bool strict,
	                    std::map<size_t, size_t> thresholds) {
		node_durations.reserve(result.graph.size());
		node_has_duration.reserve(result.graph.size());
		for (const auto& n : result.graph) {
			node_has_duration.push_back(n.duration.has_value() ? 1 : 0);
			node_durations.push_back(n.duration.value_or(0));
		}
		std::map<Pool, size_t> pool_index;
		for (size_t i = 0; i < result.events.size(); ++i) {
			const auto& e = *result.events[i];
			if (e.replay_release_ns() > distance(input.begin_ns(), input.end_ns()))
				return "invalid_release";
			result.graph[i].release_ns = e.replay_release_ns();
			earliest = std::min(earliest, e.stamp().normalized_ns());
			if (!e.has_replay_resource())
				continue;
			const auto& spec = e.replay_resource();
			if (spec.discipline() != v1::ReplayResource::FIFO_PRIORITY || !spec.capacity() ||
			    !has_resource(e, spec.pool()) || e.execution().kind() == v1::TARGET_BOUNDARY)
				return "unknown_resource_discipline";
			if (strict && (!detail::verified_pool_member(e) || input.targeted_slice()))
				return "incomplete_resource_pool";
			auto [it, inserted] = pool_index.emplace(Pool{e.host_id(), key(spec.pool())}, pools.size());
			if (inserted)
				pools.push_back({std::to_string(it->second), spec.capacity()});
			else if (pools[it->second].capacity != spec.capacity())
				return "invalid_resource_capacity";
			pool_of.emplace(i, it->second);
		}
		for (const auto& [index, _] : pool_of) {
			const auto& e = *result.events[index];
			if (!e.has_storage_io())
				continue;
			if (e.storage_io().phase() != v1::StorageIO::DEVICE_SERVICE ||
			    !e.storage_io().accepted().empty() || e.storage_io().has_retry_after() ||
			    !detail::verified_pool_member(e))
				return "incomplete_resource_pool";
			queued_starts.emplace(index, distance(earliest, e.stamp().normalized_ns()));
		}
		bool dynamic_exit = false;
		for (const auto& threshold : thresholds) {
			const auto i = threshold.first;
			const auto& event = *result.events[i];
			const auto& gate =
			        event.has_wait() ? event.wait().replay_gate() : event.storage_io().replay_gate();
			dynamic_exit |= gate.has_timeout_exit_ns() || !gate.winner_costs().empty();
			if (!event.has_wait())
				continue;
			const auto start = distance(earliest, event.stamp().normalized_ns());
			if (event.wait().has_timeout_ns()) {
				uint64_t deadline;
				if (!add_duration(start, event.wait().timeout_ns(), deadline))
					return "invalid_timeout";
				if (!gate.has_timeout_exit_ns())
					deadlines.emplace(i, deadline);
			}
			for (auto index : result.graph[i].prerequisites) {
				const auto& parent = *result.events[index];
				if (!parent.has_replay_resource())
					continue;
				if (parent.replay_release_ns() < start)
					return "invalid_release";
				queued_starts.emplace(index, distance(earliest, parent.stamp().normalized_ns()));
			}
		}
		if (pools.empty() && !dynamic_exit) {
			dag.emplace(std::move(result.graph), 0, std::move(thresholds));
		} else {
			if (result.graph.size() < result.events.size())
				return "incomplete_resource_pool";
			for (const auto& other : input.events()) {
				auto unmodeled = [&](const v1::Identity& id) {
					return pool_index.contains({other.host_id(), key(id)}) &&
					       (!result.positions.contains(key(other.id())) ||
					        !other.has_replay_resource() ||
					        key(id) != key(other.replay_resource().pool()));
				};
				if ((other.has_replay_resource() && unmodeled(other.replay_resource().pool())) ||
				    (other.has_actor() && unmodeled(other.actor())) ||
				    std::ranges::any_of(other.resources(), unmodeled))
					return "incomplete_resource_pool";
			}
			for (size_t i = 0; i < result.graph.size(); ++i) {
				auto& task = tasks.emplace_back();
				if (!result.graph[i].duration)
					return "unmodeled_service";
				task.duration_ns = *result.graph[i].duration;
				task.prerequisites = std::move(result.graph[i].prerequisites);
				if (auto threshold = thresholds.find(i); threshold != thresholds.end())
					task.minimum_ready = threshold->second;
				if (i >= result.events.size()) {
					if (task.duration_ns)
						return "unmodeled_service";
					continue;
				}
				task.release_ns = result.graph[i].release_ns;
				task.source = result.events[i]->id().source_instance();
				task.sequence = result.events[i]->id().sequence();
				const auto& e = *result.events[i];
				const auto& gate = e.has_wait() ? e.wait().replay_gate() : e.storage_io().replay_gate();
				if (task.minimum_ready && !gate.winner_costs().empty()) {
					if (task.duration_ns < gate.cancellation_barrier_ns())
						return "invalid_exit_cost";
					const auto base = task.duration_ns - gate.cancellation_barrier_ns();
					for (const auto& cost : gate.winner_costs()) {
						auto pos = result.positions.find(key(cost.winner()));
						uint64_t duration;
						if (pos == result.positions.end() ||
						    !add_duration(base, cost.cancellation_ns(), duration) ||
						    !task.winner_durations.emplace(pos->second, duration).second)
							return "invalid_exit_cost";
					}
				}
				if (task.minimum_ready && gate.has_timeout_exit_ns()) {
					uint64_t expiry;
					if (!e.wait().has_timeout_ns() ||
					    !add_duration(distance(earliest, e.stamp().normalized_ns()),
					                  e.wait().timeout_ns(), expiry))
						return "invalid_timeout";
					task.timeout_ns = expiry;
					task.timeout_exit_ns = gate.timeout_exit_ns();
				}
				if (strict && !pools.empty() && task.duration_ns &&
				    !result.events[i]->has_replay_release_ns())
					return "unknown_release";
				if (auto pool = pool_of.find(i); pool != pool_of.end()) {
					task.resource_pool = pools[pool->second].name;
					task.priority = result.events[i]->replay_resource().priority();
				}
			}
		}
		return {};
	}

	std::optional<uint64_t> run(const Scenario& scenario, const SolveBudget& budget, v1::Simulation& output,
	                            std::vector<uint64_t>* finishes = nullptr) {
		if (budget.interrupted())
			return {};
		std::vector<uint64_t> scratch;
		if (!deadlines.empty() && !finishes)
			finishes = &scratch;
		auto on_time = [&](const auto& values) {
			for (const auto& [index, deadline] : deadlines) {
				if (index >= values.size() || values[index] >= deadline) {
					output.set_status("timeout_outcome_changed");
					return false;
				}
			}
			return true;
		};
		if (dag) {
			auto duration = dag->replay(scenario.reductions, budget, finishes);
			if (!duration)
				output.set_status("invalid_graph");
			if (duration && finishes && !on_time(*finishes))
				return {};
			return duration;
		}
		auto resources = pools;
		for (auto [pool, capacity] : scenario.capacities)
			resources[pool].capacity = capacity;
		auto result = simulate_discrete_events(tasks, resources, 0, scenario.reductions);
		if (!result.valid) {
			output.set_status(result.status);
			return {};
		}
		if (scenario.reductions.empty() && scenario.capacities.empty()) {
			for (const auto& [index, expected] : queued_starts)
				if (result.start_ns[index] != expected) {
					output.set_status("queue_baseline_mismatch");
					return {};
				}
		}
		if (!on_time(result.finish_ns))
			return {};
		if (finishes)
			*finishes = std::move(result.finish_ns);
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

}  // namespace

bool matches_class(const v1::Event& event, const v1::Intervention& change) {
	if (change.has_match_operation() && !change.match_operation().empty()) {
		if (event_operation_name(event) != change.match_operation()) {
			return false;
		}
	}
	if (change.has_match_resource_kind() && !change.match_resource_kind().empty()) {
		const bool ok = std::ranges::any_of(event.resources(), [&](const auto& r) {
			if (!stable(r) || r.kind() != change.match_resource_kind()) {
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

namespace {
struct Interventions {
	Scenario joint;
	Scenario minimum;
	Scenario maximum;
	std::vector<std::vector<std::pair<size_t, uint64_t>>> matched;
	std::vector<size_t> indices;
	std::set<std::string> assumptions;
	bool sensitivity = false;

	std::string digest(const detail::Solved& result, const Model& model) const {
		std::vector<std::string> targets;
		auto include = [&](size_t node, char mode, uint64_t amount) {
			const auto& id = result.events[node]->id();
			targets.push_back(std::format("{}:{}:{}:{}:{};", mode, id.source_instance().size(),
			                              id.source_instance(), id.sequence(), amount));
		};
		for (auto [node, reduction] : joint.reductions)
			include(node, 'r', reduction);
		for (auto [node, pool] : model.pool_of) {
			if (const auto it = joint.capacities.find(pool); it != joint.capacities.end())
				include(node, 'c', it->second);
		}
		std::ranges::sort(targets);
		std::string bytes;
		for (const auto& target : targets)
			bytes.append(target);
		return sha256_hex(bytes);
	}

	bool parse(const detail::Solved& result, const Model& model, const std::vector<v1::Intervention>& changes) {
		std::set<size_t> seen;
		for (const auto& change : changes) {
			if (change.has_speedup_percent()) {
				const uint32_t pct = change.speedup_percent();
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

struct ScenarioCacheKey {
	Scenario scenario;
	std::string expanded_targets_digest;
	uint64_t revision = 0;
	std::string model_name;
	std::string policy_digest;
	auto operator<=>(const ScenarioCacheKey&) const = default;
};

struct CachedScenarioRun {
	std::optional<uint64_t> duration;
	std::vector<uint64_t> finishes;
	bool has_finishes = false;
	std::string failure_status;
};

struct ScenarioEvaluator {
	Model& model;
	std::string expanded_targets_digest;
	uint64_t revision = 0;
	std::string model_name;
	std::string policy_digest;
	JointReplayStats* stats = nullptr;
	std::map<ScenarioCacheKey, CachedScenarioRun> cache;

	std::optional<uint64_t> run(const Scenario& scenario, const SolveBudget& budget, v1::Simulation& output,
	                            std::vector<uint64_t>* finishes = nullptr) {
		if (stats)
			++stats->total_scenario_requests;
		if (budget.interrupted())
			return {};
		ScenarioCacheKey key{
		        .scenario = scenario,
		        .expanded_targets_digest = expanded_targets_digest,
		        .revision = revision,
		        .model_name = model_name,
		        .policy_digest = policy_digest,
		};
		if (const auto it = cache.find(key); it != cache.end()) {
			if (!finishes || it->second.has_finishes) {
				if (stats)
					++stats->cache_hits;
				if (!it->second.duration && !it->second.failure_status.empty())
					output.set_status(it->second.failure_status);
				if (finishes && it->second.has_finishes)
					*finishes = it->second.finishes;
				return it->second.duration;
			}
		}
		if (stats)
			++stats->unique_model_runs;
		const auto prev_status = output.status();
		std::vector<uint64_t> captured;
		const auto res = model.run(scenario, budget, output, finishes ? &captured : nullptr);
		CachedScenarioRun entry;
		entry.duration = res;
		if (!res && output.status() != prev_status)
			entry.failure_status = output.status();
		if (finishes && res) {
			entry.finishes = captured;
			entry.has_finishes = true;
			*finishes = std::move(captured);
		}
		cache[std::move(key)] = std::move(entry);
		return res;
	}
};

bool effects(ScenarioEvaluator& evaluator, const Interventions& interventions,
             const std::vector<v1::Intervention>& changes, uint64_t baseline, uint64_t joint, v1::Simulation& output,
             const SolveBudget& budget) {
	const __int128 delta = static_cast<__int128>(baseline) - joint;
	__int128 interaction = delta;
	auto fits = [&](const __int128 value) {
		if (value >= INT64_MIN && value <= INT64_MAX)
			return true;
		output.set_status("duration_overflow");
		return false;
	};
	if (!fits(delta))
		return false;
	for (size_t i = 0; i < changes.size(); ++i) {
		auto& effect = *output.add_effects();
		effect.set_intervention_key(sha256_hex(scenario_key({changes[i]})));
		if (changes[i].has_event())
			*effect.mutable_event() = changes[i].event();
		__int128 standalone = delta, marginal = delta;
		if (changes.size() > 1) {
			Scenario item;
			auto rest = interventions.joint;
			if (changes[i].has_capacity()) {
				const auto pool = evaluator.model.pool_of.at(interventions.indices[i]);
				item.capacities.emplace(pool, changes[i].capacity());
				rest.capacities.erase(pool);
			} else {
				for (auto [idx, red] : interventions.matched[i]) {
					item.reductions.emplace(idx, red);
					rest.reductions.erase(idx);
				}
			}
			const auto single = evaluator.run(item, budget, output);
			const auto others = evaluator.run(rest, budget, output);
			if (!single || !others)
				return false;
			standalone = static_cast<__int128>(baseline) - *single;
			marginal = static_cast<__int128>(*others) - joint;
		}
		if (!fits(standalone) || !fits(marginal))
			return false;
		interaction -= standalone;
		effect.set_standalone_delta_ns(standalone);
		effect.set_marginal_delta_ns(marginal);
		if (standalone >= 0)
			effect.set_standalone_benefit_ns(standalone);
		if (marginal >= 0)
			effect.set_marginal_benefit_ns(marginal);
	}
	if (!fits(interaction))
		return false;
	output.set_signed_delta_ns(delta);
	output.set_interaction_ns(interaction);
	return true;
}

v1::Simulation replay(const v1::WindowInput& input, const std::vector<v1::Intervention>& changes,
                      CalibrationCheck calibration, const SolveBudget& budget, bool use_window_measurement,
                      JointReplayStats* stats) {
	v1::Simulation simulation;
	simulation.set_graph_revision(input.revision());
	simulation.set_status("model_unvalidated");
	if (changes.empty() || changes.size() > 128 || !std::ranges::all_of(changes, valid_intervention)) {
		simulation.set_status("invalid_intervention");
		return simulation;
	}
	if (!matches(calibration, input, changes) || (!use_window_measurement && !calibration.observed_baseline_ns))
		return simulation;
	auto result = detail::build(input, budget);
	const bool externally_calibrated = !use_window_measurement && calibration.scope.has_value();
	const bool strict = externally_calibrated && calibration.scope->require_complete_model;
	for (size_t index = 0; index < result.events.size(); ++index) {
		const auto* event = result.events[index];
		if ((event->activity().activity_kind() == "cuda_nccl_kernel" ||
		     (strict && event->has_collective() &&
		      (event->collective().phase() == v1::DEVICE_COMPLETE ||
		       event->collective().phase() == v1::TRANSFER))) &&
		    !detail::progress_modeled(result, index)) {
			simulation.set_status("unmodeled_service");
			return simulation;
		}
		if (event->has_wait() && !event->wait().has_replay_gate() &&
		    (event->wait().mode() == v1::ANY || event->wait().mode() == v1::QUORUM)) {
			simulation.set_status("unsupported_winner_change");
			return simulation;
		}
	}
	const bool bounded_clock_only = externally_calibrated && !strict && !result.diagnosis.truncated() &&
	                                result.diagnosis.unknown_reasons_size() == 1 &&
	                                result.diagnosis.unknown_reasons(0) == "uncertain_clock_duration";
	const bool model_complete = (result.diagnosis.status() == "COMPLETE" || bounded_clock_only) &&
	                            (result.replayable || (externally_calibrated && result.calibrated_dag_replayable));
	if (!model_complete || result.diagnosis.truncated()) {
		simulation.set_status("incomplete_execution_model");
		return simulation;
	}
	std::map<size_t, size_t> thresholds;
	if (!detail::bind_replica_races(result, input, budget, thresholds)) {
		simulation.set_status("unsupported_winner_change");
		return simulation;
	}
	if (!thresholds.empty())
		simulation.add_assumptions("equivalent_candidates_with_verified_exit_cost_and_release");
	Model model;
	if (auto error = model.prepare(result, input, strict, std::move(thresholds)); !error.empty()) {
		simulation.set_status(error);
		return simulation;
	}
	simulation.set_model(model.dag ? "fixed_dag" : "resource_constrained");
	Interventions interventions;
	if (!interventions.parse(result, model, changes)) {
		simulation.set_status("invalid_intervention");
		return simulation;
	}
	if (interventions.sensitivity && !model.dag) {
		simulation.set_status("unsupported_resource_sensitivity");
		return simulation;
	}
	simulation.set_expanded_targets_digest(interventions.digest(result, model));
	if (use_window_measurement) {
		const auto finish = end(*result.events.front())->normalized_ns();
		if (finish < model.earliest)
			return simulation;
		calibration.observed_baseline_ns = distance(model.earliest, finish);
	}
	simulation.set_observed_baseline_ns(*calibration.observed_baseline_ns);
	ScenarioEvaluator evaluator{
	        .model = model,
	        .expanded_targets_digest = simulation.expanded_targets_digest(),
	        .revision = input.revision(),
	        .model_name = simulation.model(),
	        .policy_digest = deterministic_policy_digest(input.solver_policy()),
	        .stats = stats,
	        .cache = {},
	};
	std::vector<uint64_t> finishes;
	const auto baseline = evaluator.run({}, budget, simulation, &finishes);
	if (!baseline)
		return simulation;
	simulation.set_predicted_baseline_ns(*baseline);
	if (!validate_baseline_calibration(*baseline, calibration)) {
		simulation.add_rejection_reasons("baseline_error");
		return simulation;
	}
	const auto before = detail::gpu_busy_time(result, model.node_durations, finishes, {});
	const auto baseline_finishes = finishes;
	const auto scenario = evaluator.run(interventions.joint, budget, simulation, &finishes);
	if (!scenario)
		return simulation;
	simulation.set_scenario_ns(*scenario);
	const auto slow =
	        interventions.sensitivity ? evaluator.run(interventions.minimum, budget, simulation) : scenario;
	const auto fast =
	        interventions.sensitivity ? evaluator.run(interventions.maximum, budget, simulation) : scenario;
	if (!slow || !fast || !effects(evaluator, interventions, changes, *baseline, *scenario, simulation, budget)) {
		simulation.clear_effects();
		simulation.clear_scenario_ns();
		return simulation;
	}
	detail::allocation_delta(result, baseline_finishes, finishes, model.node_durations,
	                         interventions.joint.reductions, simulation);
	if (before) {
		const auto after =
		        detail::gpu_busy_time(result, model.node_durations, finishes, interventions.joint.reductions);
		if (after) {
			const __int128 delta = static_cast<__int128>(*before) - *after;
			if (delta >= INT64_MIN && delta <= INT64_MAX) {
				simulation.set_gpu_busy_delta_ns(static_cast<int64_t>(delta));
				simulation.add_assumptions("modeled_device_service_union_not_allocation_or_billing");
			}
		}
	}
	simulation.set_status(model.dag ? "fixed_dag_prediction" : "resource_constrained_prediction");
	if (*scenario > *baseline)
		simulation.set_status("predicted_regression");
	simulation.set_sensitivity_kind(interventions.sensitivity ? "monotone_input_range" : "scenario_point");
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
	if (model.dag) {
		simulation.mutable_benefit_bounds()->set_lower_ns(*baseline - *slow);
		simulation.mutable_benefit_bounds()->set_upper_ns(*baseline - *fast);
	}
	if (*baseline >= *scenario)
		simulation.set_benefit_ns(*baseline - *scenario);
	return simulation;
}

v1::Simulation checked_replay(const v1::WindowInput& input, const std::vector<v1::Intervention>& changes,
                              const CalibrationCheck& calibration, const SolveBudget& budget, bool window,
                              JointReplayStats* stats) {
	if (stats)
		*stats = {};
	auto result = replay(input, changes, calibration, budget, window, stats);
	if (budget.interrupted()) {
		result.Clear();
		result.set_graph_revision(input.revision());
		result.set_status(budget.stop.stop_requested() ? "cancelled" : "deadline_exceeded");
	}
	if (!result.has_signed_delta_ns() && result.rejection_reasons().empty())
		result.add_rejection_reasons(result.status() == "model_unvalidated" ? "missing_independent_holdout"
		                                                                    : result.status());
	if (changes.size() <= 128)
		result.set_scenario_key(sha256_hex(scenario_key(changes)));
	return result;
}

}  // namespace

v1::Simulation simulate_with_stats(const v1::WindowInput& input, const std::vector<v1::Intervention>& changes,
                                   const CalibrationCheck& calibration, JointReplayStats* stats,
                                   const SolveBudget& budget) {
	return checked_replay(input, changes, calibration, budget, false, stats);
}

v1::Simulation simulate_with_stats(const v1::WindowInput& input, const std::vector<v1::Intervention>& changes,
                                   bool calibrated, JointReplayStats* stats, const SolveBudget& budget) {
	return checked_replay(input, changes, CalibrationCheck{.calibrated = calibrated}, budget, true, stats);
}

v1::Simulation simulate(const v1::WindowInput& input, const std::vector<v1::Intervention>& changes,
                        const CalibrationCheck& calibration, const SolveBudget& budget) {
	return simulate_with_stats(input, changes, calibration, nullptr, budget);
}

v1::Simulation simulate(const v1::WindowInput& input, const std::vector<v1::Intervention>& changes, bool calibrated,
                        const SolveBudget& budget) {
	return simulate_with_stats(input, changes, calibrated, nullptr, budget);
}

}  // namespace etrace::causality
