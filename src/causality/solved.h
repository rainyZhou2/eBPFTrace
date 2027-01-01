#pragma once

#include "analysis/path_witness.h"
#include "causality/window.h"

namespace etrace::causality::partition {
struct Trial;
}

namespace etrace::causality::detail {

constexpr int kMaxEvidenceGaps = 64;

struct Solved {
	v1::Diagnosis diagnosis;
	std::vector<DagNode> graph;
	std::vector<const v1::Event*> events;
	absl::flat_hash_map<EventKey, size_t> positions;
	std::map<std::string, std::set<std::string>> probe_gaps;
	bool replayable = true;
	bool calibrated_dag_replayable = true;
};

struct NodeBindings {
	std::set<std::string> reasons;
	std::vector<v1::DependencyEdge> edges;
	size_t candidate_scans = 0;
};

struct GraphCache {
	using OwnedKey = std::pair<std::string, uint64_t>;
	v1::WindowInput snapshot;
	std::map<OwnedKey, NodeBindings> resolved;
	size_t bytes = 0;
	size_t reused = 0;
	PathCache paths;

	bool prepare(const v1::WindowInput& input, const Window& window, const SolveBudget& budget);
	const NodeBindings* lookup(const v1::Event& event);
	void remember(const v1::Event& event, const NodeBindings& bindings, size_t limit);
};

Solved build(const v1::WindowInput& input, const SolveBudget& budget, GraphCache* cache = nullptr,
             const v1::ImpactFilter* impact = nullptr, partition::Trial* trial = nullptr);
void finish_report(Solved& result, const Window& window, const Path& path, std::set<EventKey>& evidence,
                   const std::set<std::string>& reasons, const SolveBudget& budget);
void interrupt_report(v1::Diagnosis& out, const SolveBudget& budget);
void bound_report(v1::Diagnosis& out, const Window& window, const SolveBudget& budget, const v1::ImpactFilter* impact);

}  // namespace etrace::causality::detail
