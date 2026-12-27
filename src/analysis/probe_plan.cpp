#include "analysis/probe_plan.h"
#include "analysis/probe_cost.h"

#include <algorithm>
#include <map>
#include <optional>
#include <string_view>
#include <vector>

#include "causality/v1/service.pb.h"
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
	if (catalog.has_profile())
		*input.mutable_profile() = catalog.profile();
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

std::string plan_identifier(const std::string& id, uint64_t revision, const v1::ProbePlan& plan) {
	v1::PlanAssignment binding;
	binding.set_diagnosis_id(id);
	binding.set_revision(revision);
	binding.set_policy_epoch(revision);
	*binding.mutable_plan() = plan;
	return sha256_hex(binding.SerializeAsString());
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
			plan.set_cost_version(observation.capabilities().profile().version());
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
