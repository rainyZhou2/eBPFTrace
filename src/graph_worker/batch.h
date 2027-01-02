#pragma once

#include <condition_variable>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <span>
#include <stop_token>
#include <string>
#include <thread>
#include <utility>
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

class WorkerSlotPool {
public:
	using Task = WorkerBatch::Task;
	explicit WorkerSlotPool(size_t concurrency, CostScheduling options = {});
	~WorkerSlotPool();

	WorkerSlotPool(const WorkerSlotPool&) = delete;
	WorkerSlotPool& operator=(const WorkerSlotPool&) = delete;

	size_t submit_available(std::span<const Job> candidates, const Task& task);
	void drain(std::stop_token stop = {});
	DispatchStats consume_usage();
	size_t confirmed_total() const;
	size_t active_slots() const;

private:
	struct InflightItem;
	struct Account {
		uint64_t debt = 0;
		uint64_t pending = 0;
		uint64_t estimate = 0;
	};
	void prepare_accounts_locked(std::span<const Job> candidates);
	void worker_loop(std::stop_token stop, size_t slot);

	std::vector<IncrementalSolver> solvers_;
	CostScheduling options_;
	mutable std::mutex mu_;
	std::condition_variable_any work_cv_;
	std::condition_variable_any idle_cv_;
	std::deque<std::shared_ptr<InflightItem>> ready_;
	std::set<std::pair<std::string, uint64_t>> inflight_;
	std::map<std::string, Account, std::less<>> accounts_;
	DispatchStats usage_;
	size_t active_or_queued_ = 0;
	size_t confirmed_total_ = 0;
	bool closing_ = false;
	std::vector<std::jthread> threads_;
};

}  // namespace etrace::causality
