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
	std::vector<EventKey> evidence;
	bool confirmed = false;
	std::string reason;
};

// Models the Resource Graph (wait-for / ownership) independently from the
// time-unfolded Execution DAG so cycles can be detected as deadlock candidates
// without corrupting critical-path computation (SPEC §8).
class ResourceGraph {
public:
	void build(const Window& window, size_t edge_limit = SolveBudget{}.max_edges,
	           const std::set<const v1::Event*>* roots = nullptr);
	std::vector<DeadlockCandidate> detect_cycles(size_t shards = 0) const;
	bool truncated() const noexcept { return truncated_; }
	size_t edge_count() const noexcept { return edge_count_; }

private:
	using Participant = std::pair<std::string_view, ResourceKey>;
	struct Target {
		Participant to;
		bool complete_identity = false;
		EventKey waiter;
		EventKey owner;
		const v1::WaitCondition* condition = nullptr;
	};

	using Members = std::set<Participant>;
	using Component = std::vector<Participant>;
	std::vector<Component> components(const Members& nodes, bool verified, size_t shards) const;
	Members blocked_actors() const;
	DeadlockCandidate describe(const Component& component, bool confirmed) const;

	std::map<Participant, std::vector<Target>> adj_;
	std::map<EventKey, std::vector<EventKey>> renewals_;

	bool has_gaps_ = false;
	bool truncated_ = false;
	size_t edge_count_ = 0;
};

}  // namespace etrace::causality
