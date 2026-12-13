#pragma once

#include <cstdint>
#include <optional>
#include <vector>

#include "causality/v1/diagnosis.pb.h"
#include "causality/v1/events.pb.h"

namespace etrace::causality {

struct BoundedDuration {
	uint64_t lower_ns = 0;
	std::optional<uint64_t> upper_ns;
};

struct IntervalDagNode {
	BoundedDuration duration;
	std::vector<size_t> prerequisites;
	std::vector<BoundedDuration> edge_separations;
};

// Propagates [lower_ns, upper_ns] bounds across an acyclic Execution DAG
// accounting for clock uncertainty and missing upper bounds (SPEC §9.2).
BoundedDuration propagate_dag_bounds(const std::vector<IntervalDagNode>& graph, size_t target);

BoundedDuration event_duration_bounds(const v1::Event& event);

}  // namespace etrace::causality
