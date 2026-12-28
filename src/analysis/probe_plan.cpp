#include "analysis/probe_plan.h"
#include "analysis/probe_cost.h"

#include <algorithm>
#include <map>
#include <optional>
#include <string_view>
#include <vector>

#include "causality/v1/service.pb.h"
#include "core/causality/facts.h"
#include "platform/digest.h"

namespace etrace::causality {
namespace {

using Catalog = std::map<std::string_view, const v1::SourceCapability*>;
using Choices = std::map<std::string_view, const v1::SourceCapability*>;

bool closure(const Catalog& catalog, const v1::SourceCapability& source, Choices& choices,
             std::set<std::string_view>& visiting, std::vector<const v1::SourceCapability*>& order) {
	if (visiting.contains(source.name())) {
		return false;
	}
	if (choices.contains(source.name())) {
		return true;
	}
	if (!source.active() && (!source.configurable() || source.estimated_events_per_second() == 0 ||
	                         !source.unavailable_reason().empty())) {
		return false;
	}
	visiting.insert(source.name());
	for (const auto& name : source.prerequisites()) {
		auto prerequisite = catalog.find(name);
		if (prerequisite == catalog.end() ||
		    !closure(catalog, *prerequisite->second, choices, visiting, order)) {
			return false;
		}
	}
	visiting.erase(source.name());
	choices.emplace(source.name(), &source);
	if (!source.active()) {
		order.push_back(&source);
	}
	return true;
}

bool resolves(const v1::SourceCapability& source, std::string_view gap) {
	const auto& name = source.name();
	if (gap == "missing_mutex_release")
		return name == "pthread_lock";
	if (gap == "missing_rwlock_release")
		return name == "pthread_rwlock";
	if (gap == "missing_spin_release")
		return name == "pthread_spin" && source.version().find("acquire-only") == std::string::npos;
	// Older catalogs advertised the same generic gaps for incompatible synchronization families.
	return !name.starts_with("pthread_") ||
	       (gap != "missing_lock_release" && gap != "unverified_resource_lifetime");
}

bool compatible(const Choices& selected) {
	std::set<std::string_view> groups;
	for (const auto& [_, source] : selected) {
		if (!source->exclusivity_group().empty() && !groups.insert(source->exclusivity_group()).second) {
			return false;
		}
	}
	return true;
}

constexpr std::string_view kPlanner = "heuristic-v2";

uint32_t weight(std::string_view gap) {
	if (gap == "missing_runqueue_quota" || gap == "missing_mutex_release" || gap == "missing_rwlock_release" ||
	    gap == "missing_spin_release")
		return 2;
	return 1;
}

constexpr std::string_view kMeasured = "profile-v3";
std::string fingerprint(const Choices& sources, const v1::CapabilitySnapshot& catalog) {
	v1::CapabilitySnapshot input;
	if (catalog.has_profile()) {
		*input.mutable_profile() = catalog.profile();
		for (auto& estimate : *input.mutable_profile()->mutable_sources()) {
			estimate.clear_attempts();
			estimate.clear_resolved();
		}
	}
	for (const auto& [_, source] : sources)
		*input.add_sources() = *source;
	return sha256_hex(input.SerializeAsString());
}

struct Candidate {
	Choices sources;
	std::vector<const v1::SourceCapability*> enable;
	std::set<std::string> covered;
	uint32_t cost = 0;
	uint32_t utility = 0;
	ProbeBudget budget;
	uint64_t gain = 0, normalized = 0;
};

}  // namespace

std::string workload_shape(const v1::WorkloadPhase& w) {
	v1::WorkloadPhase shape;
	shape.set_run_key(w.run_key());
	shape.set_workload_kind(w.workload_kind());
	shape.set_phase(w.phase());
	shape.set_engine_version(w.engine_version());
	shape.set_engine_epoch(w.engine_epoch());
	shape.set_model_version(w.model_version());
	shape.set_model_id(w.model_id());
	shape.set_measurement_scope(w.measurement_scope());
	shape.set_parallel_group(w.parallel_group());
	shape.set_parallel_mode(w.parallel_mode());
	shape.set_step_contract(w.step_contract());
	shape.set_world_size(w.world_size());
	shape.set_input_tokens(w.input_tokens());
	shape.set_output_tokens(w.output_tokens());
	shape.set_reused_tokens(w.reused_tokens());
	shape.set_draft_tokens(w.draft_tokens());
	shape.set_accepted_tokens(w.accepted_tokens());
	return sha256_hex(shape.SerializeAsString());
}

std::string comparison_key(const v1::Event& e) {
	std::string key;
	auto append = [&](std::string_view field) {
		key += std::to_string(field.size()) + ":";
		key += field;
	};
	append(e.provider());
	if (!e.workload_cohort().empty())
		append(e.workload_cohort());
	if (!e.probe_source().empty())
		append(e.probe_source());
	if (!e.workload_class().empty() && e.workload_class() != "unclassified")
		append(e.workload_class());
	auto phase = latency_kind(e);
	if (!phase.empty()) {
		append(phase);
		if (e.has_workload_phase())
			append(workload_shape(e.workload_phase()));
	} else if (e.has_wait() || e.has_synchronization()) {
		const auto& wait = e.wait();
		const bool lock =
		        e.provider() == "etrace-linux" &&
		        std::ranges::any_of(e.resources(), [](const auto& id) { return id.kind() == "lock"; });
		const bool acquisition =
		        e.has_synchronization() && e.synchronization().action() == v1::Synchronization::ACQUIRE;
		const bool lock_wait = e.has_wait() &&
		                       (wait.completion_relation() == v1::LOCK_RELEASE ||
		                        wait.completion_relation() == v1::RELATION_UNSPECIFIED) &&
		                       (wait.mode() == v1::ALL || wait.mode() == v1::PREDICATE_UNSPECIFIED);
		if (lock && (acquisition || lock_wait)) {
			append("lock_acquisition");
			for (const auto& id : e.resources())
				if (id.kind() == "lock_mode")
					append(id.opaque_id());
		} else {
			append(e.has_wait() ? "wait" : "synchronization");
			if (e.has_synchronization())
				append(v1::Synchronization::Action_Name(e.synchronization().action()));
			append(v1::Relation_Name(wait.completion_relation()));
			append(v1::Predicate_Name(wait.mode()));
		}
		std::set<std::string_view> families;
		for (const auto& resource : e.resources())
			families.insert(resource.kind());
		for (const auto& resource : e.wait().prerequisites())
			families.insert(resource.kind());
		for (auto kind : families)
			append(kind);
	} else if (e.has_observation())
		append(v1::ObservedInterval::Kind_Name(e.observation().kind()));
	else if (e.execution().kind() == v1::CPU_RUNNABLE)
		append("runnable");
	else
		return {};
	return sha256_hex(key);
}

std::string profile_key(const v1::ProbeProfile& profile) {
	auto key = profile;
	for (auto& source : *key.mutable_sources()) {
		source.clear_attempts();
		source.clear_resolved();
	}
	return sha256_hex(key.SerializeAsString());
}

void resolve_probe_trials(v1::Diagnosis& result, const v1::WindowInput& input, const v1::DiagnosisRequest& request) {
	const auto& prior = input.solver_policy();
	if (!prior.feedback_available())
		return;
	result.clear_closed_gaps();
	result.clear_resolved_trials();
	std::set<std::string_view> resolved;
	if (!result.truncated() && !request.capture_ref().empty() && request.trials_size() <= 64) {
		std::map<EventKey, std::vector<EventKey>> parents;
		std::map<std::string_view, std::vector<EventKey>> members;
		std::map<EventKey, std::vector<std::string_view>> gates;
		for (const auto& edge : result.aggregate_edges()) {
			if (edge.grade() != v1::SEMANTIC)
				continue;
			const auto& a = edge.prerequisite();
			const auto& b = edge.dependent();
			if (a.has_event() && b.has_aggregate_id())
				members[b.aggregate_id()].push_back(key(a.event()));
			else if (a.has_aggregate_id() && b.has_event())
				gates[key(b.event())].push_back(a.aggregate_id());
		}
		for (const auto& edge : result.edges())
			if (edge.grade() == v1::SEMANTIC)
				parents[key(edge.dependent())].push_back(key(edge.prerequisite()));
		std::vector<EventKey> queue{key(result.target())};
		std::set<EventKey> visited;
		for (size_t i = 0; i < queue.size(); ++i) {
			auto links = gates.find(queue[i]);
			if (links != gates.end())
				for (const auto& gate : links->second) {
					auto candidates = members.extract(gate);
					if (!candidates.empty())
						for (auto id : candidates.mapped())
							if (visited.insert(id).second)
								queue.push_back(id);
				}
			auto it = parents.find(queue[i]);
			if (it == parents.end())
				continue;
			for (auto id : it->second)
				if (visited.insert(id).second)
					queue.push_back(id);
		}
		using Witness = std::tuple<std::string_view, std::string_view, std::string_view>;
		std::set<Witness> witnesses;
		std::map<Witness, std::set<std::string_view>> advertised;
		for (const auto& caps : input.events()) {
			if (caps.provider() != "etrace-linux" || !caps.has_capabilities())
				continue;
			for (const auto& source : caps.capabilities().sources())
				if (source.active() && source.unavailable_reason().empty())
					for (const auto& gap : source.resolves())
						if (resolves(source, gap) && !source.version().empty())
							advertised[{caps.host_id(), source.name(), source.version()}]
							        .insert(gap);
		}
		for (const auto& event : input.events())
			if (event.capture_ref() == request.capture_ref() && event.provider() == "etrace-linux" &&
			    !event.has_gap() && visited.contains(key(event.id()))) {
				if (event.probe_version().empty())
					witnesses.emplace(event.probe_source(), "", "");
				else
					for (auto gap :
					     advertised[{event.host_id(), event.probe_source(), event.probe_version()}])
						witnesses.emplace(event.probe_source(), event.probe_version(), gap);
			}
		for (const auto& trial : request.trials()) {
			const auto& gap = trial.gap();
			if (!witnesses.contains(
			            {trial.source(), trial.version(),
			             trial.version().empty() ? std::string_view{} : std::string_view(gap)}) ||
			    trial.source().empty() ||
			    std::ranges::find(prior.previous_gaps(), gap) == prior.previous_gaps().end() ||
			    std::ranges::find(result.unknown_reasons(), gap) != result.unknown_reasons().end())
				continue;
			*result.add_resolved_trials() = trial;
			resolved.insert(gap);
		}
	}
	result.set_closed_gaps(static_cast<uint32_t>(resolved.size()));
	result.set_unproductive_rounds(!resolved.empty() || result.status() == "COMPLETE"
	                                       ? 0
	                                       : std::min(2u, prior.previous_unproductive_rounds() + 1));
}

void apply_probe_feedback(v1::ProbeProfile& profile, const v1::PlanAssignment& assignment) {
	const auto key = profile_key(profile);
	if (assignment.feedback_profile() != key || assignment.feedback_size() > 32)
		return;
	for (auto& source : *profile.mutable_sources()) {
		for (const auto& trial : assignment.feedback()) {
			if (trial.profile() != key || trial.source() != source.name() ||
			    trial.version() != source.version() || trial.gap() != source.gap() ||
			    trial.resolved() > trial.attempts() || trial.attempts() > 256 ||
			    UINT32_MAX - source.attempts() < trial.attempts())
				continue;
			source.set_attempts(source.attempts() + trial.attempts());
			source.set_resolved(source.resolved() + trial.resolved());
			break;
		}
	}
}

v1::ProbeRecommendation probe_recommendation(const std::string& gap,
                                             const std::vector<const v1::CapabilitySnapshot*>& inventories) {
	v1::ProbeRecommendation result;
	result.set_gap(gap.substr(0, 128));
	result.set_action("UNSUPPORTED");
	result.set_reason("no_eligible_live_source");
	bool listed = false;
	for (const auto* inventory : inventories) {
		for (const auto& source : inventory->sources()) {
			if (std::ranges::find(source.resolves(), gap) == source.resolves().end() ||
			    !resolves(source, gap))
				continue;
			listed = true;
			if (source.version().empty() || !source.unavailable_reason().empty()) {
				result.set_reason("unavailable_or_unversioned_source");
				continue;
			}
			if (!std::ranges::all_of(source.prerequisites(), [&](const auto& dependency) {
				    return std::ranges::any_of(inventory->sources(), [&](const auto& entry) {
					    return entry.name() == dependency && !entry.version().empty() &&
					           entry.unavailable_reason().empty() && entry.active();
				    });
			    })) {
				result.set_reason("missing_active_prerequisite");
				continue;
			}
			if (source.active() || source.configurable()) {
				result.set_reason(source.active() ? "active_source_insufficient"
				                                  : "live_plan_ineligible");
				continue;
			}
			result.set_action("MANUAL_NEXT_RUN");
			result.set_reason("restart_required:" + source.name() + "@" + source.version());
			return result;
		}
	}
	if (!listed)
		result.set_reason("missing_versioned_capability");
	return result;
}

std::string fenced_plan_id(const std::string& reservation_digest, uint64_t policy_epoch) {
	return sha256_hex("plan-v2/" + reservation_digest + "/" + std::to_string(policy_epoch));
}

std::string plan_identifier(const std::string& id, uint64_t revision, const v1::ProbePlan& plan,
                            uint64_t policy_epoch) {
	v1::PlanAssignment binding;
	binding.set_diagnosis_id(id);
	binding.set_revision(revision);
	binding.set_policy_epoch(revision);
	*binding.mutable_plan() = plan;
	auto reservation = sha256_hex(binding.SerializeAsString());
	return policy_epoch ? fenced_plan_id(sha256_hex(reservation), policy_epoch) : reservation;
}

v1::ProbePlan plan_probes(const v1::Event& observation, const std::set<std::string>& gaps, uint32_t event_budget,
                          uint32_t source_budget, uint32_t ttl_seconds) {
	v1::ProbePlan plan;
	if (observation.capabilities().sources_size() > 32 || ttl_seconds == 0 || ttl_seconds > 300 || gaps.empty()) {
		return plan;
	}
	Catalog catalog;
	Choices selected;
	for (const auto& source : observation.capabilities().sources()) {
		if (source.name().empty() || !catalog.emplace(source.name(), &source).second) {
			return plan;
		}
		if (source.active()) {
			selected.emplace(source.name(), &source);
		}
	}
	if (!compatible(selected))
		return plan;
	ProbeBudget budget(observation.capabilities());
	if (!budget.valid() || (budget.measured() && !observation.job_id().empty() &&
	                        observation.capabilities().profile().job_id() != observation.job_id()))
		return plan;
	auto remaining = gaps;
	std::set<std::string> covered;
	while (!remaining.empty() && source_budget > 0 && event_budget > 0) {
		std::optional<Candidate> best;
		for (const auto& [name, source] : catalog) {
			if (selected.contains(name)) {
				continue;
			}
			Candidate choice{.sources = selected, .budget = budget};
			std::set<std::string_view> visiting;
			if (!closure(catalog, *source, choice.sources, visiting, choice.enable) ||
			    choice.enable.size() > source_budget || !compatible(choice.sources)) {
				continue;
			}
			uint64_t cost = 0;
			std::map<std::string, uint32_t> probabilities;
			for (const auto* added : choice.enable) {
				if (!choice.budget.charge(*added)) {
					cost = 0;
					break;
				}
				cost += added->estimated_events_per_second();
				for (const auto& gap : added->resolves()) {
					if (remaining.contains(gap) && resolves(*added, gap)) {
						auto probability = budget.resolution_ppm(*added, gap);
						if (!probability)
							continue;
						probabilities[gap] = std::max(probabilities[gap], probability);
						if (choice.covered.insert(gap).second)
							choice.utility += weight(gap);
					}
				}
			}
			if (cost == 0 || cost > event_budget || choice.covered.empty()) {
				continue;
			}
			choice.cost = static_cast<uint32_t>(cost);
			for (auto& [gap, probability] : probabilities)
				choice.gain += weight(gap) * probability;
			choice.normalized = budget.measured()
			                            ? choice.budget.normalized_delta(budget) +
			                                      (cost * 1000000 + event_budget - 1) / event_budget
			                            : cost;
			const auto gain = best ? static_cast<__uint128_t>(choice.gain) * best->normalized : 0;
			const auto previous = best ? static_cast<__uint128_t>(best->gain) * choice.normalized : 0;
			if (!best || gain > previous || (gain == previous && choice.normalized < best->normalized)) {
				best = std::move(choice);
			}
		}
		if (!best) {
			break;
		}
		budget = best->budget;
		event_budget -= best->cost;
		plan.set_utility(plan.utility() + best->utility);
		source_budget -= static_cast<uint32_t>(best->enable.size());
		plan.set_estimated_events_per_second(plan.estimated_events_per_second() + best->cost);
		for (const auto* source : best->enable) {
			plan.add_sources(source->name());
		}
		for (const auto& gap : best->covered) {
			remaining.erase(gap);
			covered.insert(gap);
		}
		selected = std::move(best->sources);
	}
	if (!plan.sources().empty()) {
		plan.set_host(observation.host_id());
		plan.set_planner_version(std::string(budget.measured() ? kMeasured : kPlanner));
		if (budget.measured()) {
			*plan.mutable_incremental_cost() = budget.total();
			const auto& profile = observation.capabilities().profile();
			plan.set_cost_version(profile.version());
			plan.set_workload_class(profile.workload());
			const auto key = profile_key(profile);
			for (const auto& estimate : profile.sources()) {
				if (!covered.contains(estimate.gap()) ||
				    std::ranges::find(plan.sources(), estimate.name()) == plan.sources().end())
					continue;
				const auto& actions = selected.at(estimate.name())->resolves();
				if (std::ranges::find(actions, estimate.gap()) == actions.end())
					continue;
				auto& trial = *plan.add_trials();
				trial.set_profile(key);
				trial.set_source(estimate.name());
				trial.set_version(estimate.version());
				trial.set_gap(estimate.gap());
				trial.set_attempts(estimate.attempts());
				trial.set_resolved(estimate.resolved());
			}
		}
		plan.set_remaining_events_per_second(event_budget);
		plan.set_inputs_digest(fingerprint(selected, observation.capabilities()));
		plan.add_decision_reasons(budget.measured() ? "profile_normalized_cost_heuristic_below_30_samples"
		                                            : "heuristic_weight_per_incremental_event");
		for (const auto& gap : remaining) {
			if (plan.decision_reasons_size() >= 32)
				break;
			plan.add_decision_reasons("unresolved:" + gap.substr(0, 128));
		}
		plan.set_provider(observation.provider());
		plan.set_ttl_seconds(ttl_seconds);
		*plan.mutable_capability_evidence() = observation.id();
		for (const auto& gap : covered) {
			plan.add_covered_gaps(gap);
		}
	}
	return plan;
}

std::optional<v1::ProbePlan> authorized_plan(const v1::ProbePlan& assigned, const v1::Event& local,
                                             uint32_t event_budget, uint32_t source_budget,
                                             uint32_t remaining_seconds) {
	if (assigned.host().empty() || assigned.host() != local.host_id() || assigned.provider() != local.provider() ||
	    assigned.ttl_seconds() > 300 || assigned.sources().empty() || assigned.covered_gaps_size() > 64)
		return {};
	std::set<std::string> gaps(assigned.covered_gaps().begin(), assigned.covered_gaps().end());
	ProbeBudget budget(local.capabilities());
	if (!budget.valid() || budget.measured() != assigned.has_incremental_cost() ||
	    (budget.measured() && (assigned.planner_version() != kMeasured ||
	                           assigned.cost_version() != local.capabilities().profile().version())))
		return {};
	if (!assigned.planner_version().empty()) {
		if (assigned.planner_version() != (budget.measured() ? kMeasured : kPlanner) || !remaining_seconds ||
		    !assigned.ttl_seconds() || assigned.covered_gaps().empty() ||
		    local.capabilities().sources_size() > 32 ||
		    static_cast<size_t>(assigned.sources_size()) > source_budget)
			return {};
		Catalog catalog;
		Choices selected;
		for (const auto& source : local.capabilities().sources()) {
			if (source.name().empty() || !catalog.emplace(source.name(), &source).second)
				return {};
			if (source.active())
				selected.emplace(source.name(), &source);
		}
		uint64_t cost = 0;
		std::set<std::string> covered;
		for (const auto& name : assigned.sources()) {
			auto match = catalog.find(name);
			if (match == catalog.end() || selected.contains(name))
				return {};
			const auto& source = *match->second;
			if (!budget.charge(source) || !source.configurable() || !source.estimated_events_per_second() ||
			    !source.unavailable_reason().empty())
				return {};
			for (const auto& dependency : source.prerequisites())
				if (!selected.contains(dependency))
					return {};
			selected.emplace(name, &source);
			cost += source.estimated_events_per_second();
			for (const auto& gap : source.resolves())
				if (gaps.contains(gap) && resolves(source, gap))
					covered.insert(gap);
		}
		if (!compatible(selected) || cost > event_budget || cost != assigned.estimated_events_per_second() ||
		    covered != gaps || fingerprint(selected, local.capabilities()) != assigned.inputs_digest() ||
		    (budget.measured() &&
		     budget.total().SerializeAsString() != assigned.incremental_cost().SerializeAsString()))
			return {};
		std::set<std::string_view> needed;
		for (auto it = assigned.sources().rbegin(); it != assigned.sources().rend(); ++it) {
			const auto& src = *selected.at(*it);
			if (!needed.contains(*it) && !std::ranges::any_of(src.resolves(), [&](const auto& gap) {
				    return gaps.contains(gap) && resolves(src, gap);
			    }))
				return {};
			needed.insert(src.prerequisites().begin(), src.prerequisites().end());
		}
		auto checked = assigned;
		checked.set_ttl_seconds(std::min(remaining_seconds, assigned.ttl_seconds()));
		return checked;
	}
	auto checked = plan_probes(local, gaps, event_budget, source_budget,
	                           std::min(assigned.ttl_seconds(), remaining_seconds));
	if (!std::ranges::equal(checked.sources(), assigned.sources()) ||
	    !std::ranges::equal(checked.covered_gaps(), assigned.covered_gaps()) ||
	    checked.estimated_events_per_second() != assigned.estimated_events_per_second())
		return {};
	*checked.mutable_capability_evidence() = assigned.capability_evidence();
	return checked;
}

}  // namespace etrace::causality
