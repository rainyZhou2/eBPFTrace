#include "analysis/probe_plan.h"
#include "analysis/probe_catalog.h"
#include "analysis/probe_cost.h"

#include <algorithm>
#include <charconv>
#include <map>
#include <optional>
#include <string_view>
#include <tuple>
#include <vector>

#include "causality/v1/service.pb.h"
#include "core/causality/facts.h"
#include "platform/digest.h"

namespace etrace::causality {
namespace probe_catalog {

bool closure(const Catalog& catalog, const v1::SourceCapability& source, Choices& choices,
             std::set<std::string_view>& visiting, std::vector<const v1::SourceCapability*>& order) {
	if (visiting.contains(source.name())) {
		return false;
	}
	if (choices.contains(source.name())) {
		return true;
	}
	if (!source.active() && ((source.has_authorized() && !source.authorized()) || !source.configurable() ||
	                         source.estimated_events_per_second() == 0 || !source.unavailable_reason().empty())) {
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

}  // namespace probe_catalog
namespace {
using probe_catalog::Catalog;
using probe_catalog::Choices;
using probe_catalog::closure;
using probe_catalog::compatible;
using probe_catalog::resolves;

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
	shape.set_routed_tokens(w.routed_tokens());
	shape.set_pipeline_stage(w.pipeline_stage());
	if (w.has_token_index())
		shape.set_token_index(w.token_index());
	return sha256_hex(shape.SerializeAsString());
}

void prioritize_probe_hosts(std::vector<v1::ProbePlan*>& plans, std::string_view seed, uint64_t revision) {
	auto priority = [](const v1::ProbePlan* plan) {
		const auto& role = plan->host_role();
		return role == "late_member" ? 0 : role == "healthy_control" ? 1 : role == "critical_resource" ? 2 : 3;
	};
	std::ranges::stable_sort(plans, {}, priority);
	if (plans.size() <= 64)
		return;
	const auto digest = sha256_hex(seed);
	uint64_t offset = 0;
	std::from_chars(digest.data(), digest.data() + 16, offset, 16);
	offset += revision ? revision - 1 : 0;
	std::vector<v1::ProbePlan*> ordered, rest;
	for (auto first = plans.begin(); first != plans.end();) {
		auto next = std::find_if(first, plans.end(), [&](auto* p) { return priority(p) != priority(*first); });
		const auto count = static_cast<size_t>(next - first);
		if (priority(*first) < 3) {
			auto chosen = first + offset % count;
			ordered.push_back(*chosen);
			rest.insert(rest.end(), first, chosen);
			rest.insert(rest.end(), chosen + 1, next);
		} else
			rest.insert(rest.end(), first, next);
		first = next;
	}
	std::rotate(rest.begin(), rest.begin() + offset % rest.size(), rest.end());
	ordered.insert(ordered.end(), rest.begin(), rest.end());
	plans.swap(ordered);
}

const char* delivery_scope(const v1::ProbeDelivery& delivery, bool shared) {
	const auto& cost = delivery.incremental_cost();
	if (cost.has_user_cpu_ppm())
		return cost.has_bpf_cpu_ppm() ? "ingest_thread+bpf_program" : "ingest_thread";
	if (cost.has_bpf_cpu_ppm())
		return "bpf_program";
	return shared ? "shared_process" : "unknown";
}

void set_delivery_rate(v1::ProbeDelivery& delivery, uint64_t duration_ns) {
	if (delivery.pending() || !duration_ns)
		return;
	const auto rate = static_cast<__uint128_t>(delivery.exported_bytes()) * 1000000000 / duration_ns;
	if (rate <= UINT64_MAX)
		delivery.mutable_incremental_cost()->set_export_bytes_per_second(static_cast<uint64_t>(rate));
}

bool comparable_workload(const v1::Event& event) {
	if (!event.workload_cohort().empty())
		return event.workload_cohort().size() == 64;
	if (!event.has_workload_phase())
		return false;
	const auto& w = event.workload_phase();
	return w.input_tokens() || (w.workload_kind() == "training" && !w.step_contract().empty());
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

namespace {
bool forbidden(const v1::SourceCapability& source) {
	return (source.has_authorized() && !source.authorized()) || source.unavailable_reason() == "permission_denied";
}

v1::ProbeRecommendation describe_candidate(const v1::SourceCapability& source, const Catalog& catalog,
                                           const v1::CapabilitySnapshot& inventory, const std::string& gap,
                                           const v1::ProbePlan* plan) {
	v1::ProbeRecommendation result;
	result.set_gap(gap.substr(0, 128));
	result.set_source(source.name());
	result.set_version(source.version());
	result.set_action("UNSUPPORTED");
	result.set_permission("local_validation_required");
	std::set<std::string_view> visiting, seen;
	std::vector<const v1::SourceCapability*> order;
	auto reject = [&](const char* reason) {
		if (result.reason().empty())
			result.set_reason(reason);
	};
	auto visit = [&](auto& self, const v1::SourceCapability& entry) -> void {
		if (seen.contains(entry.name()))
			return;
		if (!visiting.insert(entry.name()).second) {
			reject("dependency_cycle");
			return;
		}
		for (const auto& name : entry.prerequisites()) {
			const auto dependency = catalog.find(name);
			if (dependency == catalog.end()) {
				reject("missing_prerequisite");
				if (seen.insert(name).second)
					result.add_prerequisites(name.substr(0, 64));
			} else
				self(self, *dependency->second);
		}
		visiting.erase(entry.name());
		seen.insert(entry.name());
		if (&entry != &source)
			result.add_prerequisites(entry.name());
		order.push_back(&entry);
	};
	visit(visit, source);
	std::map<std::string_view, std::string_view> groups;
	auto check_group = [&](const v1::SourceCapability& entry) {
		if (entry.exclusivity_group().empty())
			return;
		auto [it, inserted] = groups.emplace(entry.exclusivity_group(), entry.name());
		if (!inserted && it->second != entry.name()) {
			result.add_conflicts(entry.exclusivity_group() + ":" + std::string(it->second) + "/" +
			                     entry.name());
			reject("mutually_exclusive_sources");
		}
	};
	ProbeBudget budget(inventory);
	std::set<std::string_view> enabled;
	for (const auto& [name, entry] : catalog) {
		if (!entry->active() && (!plan || std::ranges::find(plan->sources(), name) == plan->sources().end()))
			continue;
		check_group(*entry);
		enabled.insert(name);
		if (!entry->active() && !budget.charge(*entry))
			reject("incomplete_or_exceeded_cost_budget");
	}
	bool manual = false, unknown_cost = false;
	uint64_t events = 0;
	size_t additions = 0;
	for (const auto* entry : order) {
		if (forbidden(*entry)) {
			result.set_permission("denied");
			reject("permission_denied");
		}
		if (entry->version().empty() || !entry->unavailable_reason().empty())
			reject("unavailable_or_unversioned_source");
		if (enabled.contains(entry->name()))
			continue;
		check_group(*entry);
		manual |= !entry->configurable();
		unknown_cost |= !entry->estimated_events_per_second() || !budget.charge(*entry);
		events += entry->estimated_events_per_second();
		++additions;
	}
	if (!resolves(source, gap))
		reject("incompatible_source_family");
	if (source.active())
		reject("active_source_insufficient");
	if (!result.reason().empty())
		return result;
	if (manual) {
		result.set_action("MANUAL_NEXT_RUN");
		result.set_permission("operator_approval_required");
		result.set_reason("restart_required:" + source.name() + "@" + source.version());
	} else if (!budget.valid() || unknown_cost)
		reject("incomplete_or_exceeded_cost_budget");
	else if (events > (plan ? plan->remaining_events_per_second() : 1000))
		reject("event_budget_exhausted");
	else if (additions + (plan ? plan->sources_size() : 0) > 8)
		reject("source_budget_exhausted");
	else if (!budget.resolution_ppm(source, gap))
		reject("no_observed_resolution");
	else if (plan && std::ranges::find(plan->covered_gaps(), gap) != plan->covered_gaps().end())
		reject("covered_by_selected_source");
	else
		reject("live_plan_ineligible");
	return result;
}
}  // namespace

std::vector<v1::ProbeRecommendation> probe_recommendations(const std::string& gap, const v1::Event& inventory,
                                                           const v1::ProbePlan* selected) {
	std::vector<v1::ProbeRecommendation> results;
	const auto& caps = inventory.capabilities();
	if (caps.sources_size() > 32)
		return results;
	Catalog catalog;
	for (const auto& source : caps.sources())
		if (source.name().empty() || !catalog.emplace(source.name(), &source).second)
			return results;
	for (const auto& [name, source] : catalog) {
		if (std::ranges::find(source->resolves(), gap) == source->resolves().end() ||
		    (selected && std::ranges::find(selected->sources(), name) != selected->sources().end()))
			continue;
		auto& candidate = results.emplace_back(describe_candidate(*source, catalog, caps, gap, selected));
		candidate.set_host(inventory.host_id());
		if (inventory.has_id())
			*candidate.mutable_capability_evidence() = inventory.id();
	}
	return results;
}

v1::ProbeRecommendation probe_recommendation(const std::string& gap,
                                             const std::vector<const v1::CapabilitySnapshot*>& inventories) {
	v1::ProbeRecommendation result;
	result.set_gap(gap.substr(0, 128));
	result.set_action("UNSUPPORTED");
	result.set_permission("unknown");
	result.set_reason("missing_versioned_capability");
	for (const auto* snapshot : inventories) {
		v1::Event inventory;
		*inventory.mutable_capabilities() = *snapshot;
		for (auto& recommendation : probe_recommendations(gap, inventory)) {
			result = std::move(recommendation);
			if (result.action() == "MANUAL_NEXT_RUN")
				return result;
		}
	}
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
				trial.set_host(observation.host_id());
				trial.set_source(estimate.name());
				trial.set_version(estimate.version());
				trial.set_gap(estimate.gap());
				trial.set_attempts(estimate.attempts());
				trial.set_resolved(estimate.resolved());
			}
		} else {
			for (const auto& name : plan.sources()) {
				const auto& source = *selected.at(name);
				for (const auto& gap : source.resolves()) {
					if (source.version().empty() || !covered.contains(gap) ||
					    !resolves(source, gap) || plan.trials_size() >= 64)
						continue;
					auto& trial = *plan.add_trials();
					trial.set_host(observation.host_id());
					trial.set_source(name);
					trial.set_version(source.version());
					trial.set_gap(gap);
				}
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
			if (!budget.charge(source) || forbidden(source) || !source.configurable() ||
			    !source.estimated_events_per_second() || !source.unavailable_reason().empty())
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
