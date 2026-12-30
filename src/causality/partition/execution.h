#pragma once

#include <functional>
#include <span>
#include <string_view>

#include "analysis/critical_path.h"
#include "causality/engine.h"

namespace etrace::causality::partition {

inline constexpr size_t max_shards = 512;

enum class Status { ok, invalid_plan, edge_limit, interrupted, unsupported_gate, mismatch, incomplete };

struct Trial {
	size_t shards;
	Status status = Status::ok;
	size_t boundary_edges = 0;
	size_t processed = 0;
	std::function<Path(const std::vector<DagNode>&, size_t, std::span<const size_t>, const SolveBudget&, Trial&)>
	        dispatch;
	bool publish = false;
};

// Owners index disjoint nodes of an already validated execution DAG. Cross-shard
// transfers carry the parent's finish, never an additional copy of its duration.
Path execute(const std::vector<DagNode>& graph, size_t target, std::span<const size_t> owners,
             const SolveBudget& budget, Trial& trial);

v1::Diagnosis compare(const v1::WindowInput& input, const SolveBudget& budget, Trial& trial);
std::string_view describe(Status status);

}  // namespace etrace::causality::partition
