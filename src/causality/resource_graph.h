#pragma once

#include <map>
#include <set>
#include <string>
#include <vector>

#include "causality/window.h"
#include "core/causality/facts.h"

namespace etrace::causality {

struct DeadlockCandidate {
	std::vector<ResourceKey> cycle;
	bool confirmed = false;
	std::string reason;
};

// Models the Resource Graph (wait-for / ownership) independently from the
// time-unfolded Execution DAG so cycles can be detected as deadlock candidates
// without corrupting critical-path computation (SPEC §8).
class ResourceGraph {
public:
	void build(const Window& window, size_t edge_limit = SolveBudget{}.max_edges);
	std::vector<DeadlockCandidate> detect_cycles() const;
	bool truncated() const noexcept { return truncated_; }
	size_t edge_count() const noexcept { return edge_count_; }

private:
	struct Target {
		ResourceKey to;
		bool complete_identity = false;
	};

	std::map<ResourceKey, std::vector<Target>> adj_;
	bool has_gaps_ = false;
	bool truncated_ = false;
	size_t edge_count_ = 0;
};

}  // namespace etrace::causality
