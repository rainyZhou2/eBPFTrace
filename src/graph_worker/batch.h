#pragma once

#include <functional>
#include <map>
#include <span>
#include <stop_token>
#include <vector>

#include "causality/incremental.h"
#include "graph_worker/scheduling.h"

namespace etrace::causality {
struct Job;

class WorkerBatch {
public:
	using Task = std::function<bool(Job&, IncrementalSolver&)>;
	static constexpr size_t max_concurrency = 4;
	explicit WorkerBatch(size_t concurrency, CostScheduling options = {});
	size_t run(std::stop_token stop, std::span<Job> jobs, const Task& task);
	const DispatchStats& usage() const { return usage_; }

private:
	std::vector<IncrementalSolver> solvers_;
	CostScheduling options_;
	std::map<std::string, uint64_t> debt_;
	DispatchStats usage_;
};
}  // namespace etrace::causality
