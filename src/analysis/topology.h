#pragma once

#include <map>
#include <vector>

#include "core/causality/facts.h"

namespace etrace::causality {

enum class TopologyStatus { verified, ambiguous, incomplete };

// The window owns all immutable facts and must outlive the index.
class TopologyIndex {
public:
	void add(const v1::Event& event, bool gap);
	TopologyStatus check(const v1::Event& event) const;

private:
	struct History {
		std::vector<const v1::TopologyBinding*> bindings;
		bool incomplete = false;
	};
	std::map<std::pair<std::string_view, ResourceKey>, History> history_;
};

}  // namespace etrace::causality
