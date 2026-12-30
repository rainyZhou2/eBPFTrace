#pragma once

#include <functional>
#include <span>
#include <stop_token>
#include <vector>

#include "causality/incremental.h"

namespace etrace::causality {
struct Job;

class WorkerBatch {
public:
	using Task = std::function<bool(Job&, IncrementalSolver&)>;
	static constexpr size_t max_concurrency = 4;
	explicit WorkerBatch(size_t concurrency);
	size_t run(std::stop_token stop, std::span<Job> jobs, const Task& task);

private:
	std::vector<IncrementalSolver> solvers_;
};
}  // namespace etrace::causality
