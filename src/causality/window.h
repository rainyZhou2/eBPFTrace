#pragma once

#include <map>
#include <set>
#include <vector>

#include "analysis/collective.h"
#include "causality/engine.h"
#include "core/causality/contracts.h"
#include "core/causality/facts.h"

namespace etrace::causality {

struct Window : public ResourceView {
	Window(const v1::WindowInput& input, const SolveBudget& budget, v1::Diagnosis& diagnosis);

	const v1::Event* find_event(const EventKey& id) const override;
	std::vector<const v1::Event*> events_for_resource(const ResourceKey& resource) const override;
	bool lifecycle_allows(const v1::Event& event, const v1::Identity& resource) const override;
	bool collective_binds(const v1::Event& before, const v1::Event& after,
	                      const v1::Identity& resource) const override;

	std::map<EventKey, const v1::Event*> events;
	std::set<std::string_view> gaps;
	Collectives collectives;

private:
	struct Lifetime {
		const v1::Event* create = nullptr;
		const v1::Event* destroy = nullptr;
		bool conflict = false;
	};
	std::map<ResourceKey, Lifetime> lifetimes_;
	std::map<ResourceKey, std::vector<const v1::Event*>> resource_index_;
};

}  // namespace etrace::causality
