#pragma once

#include <map>
#include <set>

#include "analysis/collective.h"
#include "causality/engine.h"
#include "core/causality/facts.h"

namespace etrace::causality {

struct Window {
	Window(const v1::WindowInput& input, const SolveBudget& budget, v1::Diagnosis& diagnosis);

	std::map<EventKey, const v1::Event*> events;
	std::set<std::string_view> gaps;
	Collectives collectives;
	bool lifecycle_allows(const v1::Event& event, const v1::Identity& resource) const;

private:
	struct Lifetime {
		const v1::Event* create = nullptr;
		const v1::Event* destroy = nullptr;
		bool conflict = false;
	};
	std::map<ResourceKey, Lifetime> lifetimes_;
};

}  // namespace etrace::causality
