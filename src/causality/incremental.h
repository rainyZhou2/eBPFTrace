#pragma once

#include <memory>

#include "analysis/critical_path.h"
#include "causality/engine.h"

namespace etrace::causality {

namespace detail {
struct GraphCache;
}

// One cache per worker. Snapshots are owned by the solver and never reference the caller's window.
class IncrementalSolver {
public:
	IncrementalSolver();
	~IncrementalSolver();
	IncrementalSolver(const IncrementalSolver&) = delete;
	IncrementalSolver& operator=(const IncrementalSolver&) = delete;

	v1::Diagnosis solve(const v1::WindowInput& input, const SolveBudget& budget = {});
	void clear() noexcept;
	[[nodiscard]] size_t reused_nodes() const noexcept;

private:
	std::unique_ptr<detail::GraphCache> cache_;
};

// Fixed topology. Each replay starts at the immutable baseline, invalidating only changed descendants.
class IncrementalDag {
public:
	IncrementalDag(std::vector<DagNode> graph, size_t target, std::map<size_t, size_t> thresholds = {});
	[[nodiscard]] std::optional<uint64_t> duration() const noexcept { return duration_; }
	std::optional<uint64_t> replay(const std::map<size_t, uint64_t>& reductions, const SolveBudget& budget = {},
	                               std::vector<uint64_t>* finishes = nullptr);
	[[nodiscard]] size_t recomputed_nodes() const noexcept { return recomputed_; }

private:
	std::vector<DagNode> graph_;
	size_t target_;
	std::map<size_t, size_t> thresholds_;
	std::vector<size_t> order_;
	std::vector<std::vector<size_t>> children_;
	std::vector<uint64_t> baseline_;
	std::optional<uint64_t> duration_;
	size_t recomputed_ = 0;
};

}  // namespace etrace::causality
