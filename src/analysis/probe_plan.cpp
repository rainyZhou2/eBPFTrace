#include "analysis/probe_plan.h"

#include <algorithm>
#include <map>
#include <optional>
#include <string_view>
#include <vector>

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

bool compatible(const Choices& selected) {
	std::set<std::string_view> groups;
	for (const auto& [_, source] : selected) {
		if (!source->exclusivity_group().empty() && !groups.insert(source->exclusivity_group()).second) {
			return false;
		}
	}
	return true;
}

struct Candidate {
	Choices sources;
	std::vector<const v1::SourceCapability*> enable;
	std::set<std::string> covered;
	uint32_t cost = 0;
};

}  // namespace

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
	auto remaining = gaps;
	std::set<std::string> covered;
	while (!remaining.empty() && source_budget > 0 && event_budget > 0) {
		std::optional<Candidate> best;
		for (const auto& [name, source] : catalog) {
			if (selected.contains(name)) {
				continue;
			}
			Candidate choice{.sources = selected};
			std::set<std::string_view> visiting;
			if (!closure(catalog, *source, choice.sources, visiting, choice.enable) ||
			    choice.enable.size() > source_budget || !compatible(choice.sources)) {
				continue;
			}
			uint64_t cost = 0;
			for (const auto* added : choice.enable) {
				cost += added->estimated_events_per_second();
				for (const auto& gap : added->resolves()) {
					if (remaining.contains(gap)) {
						choice.covered.insert(gap);
					}
				}
			}
			if (cost == 0 || cost > event_budget || choice.covered.empty()) {
				continue;
			}
			choice.cost = static_cast<uint32_t>(cost);
			if (!best ||
			    choice.covered.size() * static_cast<uint64_t>(best->cost) > best->covered.size() * cost) {
				best = std::move(choice);
			}
		}
		if (!best) {
			break;
		}
		event_budget -= best->cost;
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
		plan.set_provider(observation.provider());
		plan.set_ttl_seconds(ttl_seconds);
		*plan.mutable_capability_evidence() = observation.id();
		for (const auto& gap : covered) {
			plan.add_covered_gaps(gap);
		}
	}
	return plan;
}

}  // namespace etrace::causality
