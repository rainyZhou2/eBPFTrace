// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include <chrono>
#include <future>

#include "graph_worker/batch.h"
#include "platform/error.h"
#include "storage/causality.h"

namespace etrace::causality {
namespace {

Job window(std::string id) {
	Job job;
	job.id = id;
	job.revision = 1;
	job.request.set_job_id(id);
	return job;
}

TEST(WorkerSlotPoolTest, BoundedHistoryPreservesVisibleDebtAndRetiresDepartedJobs) {
	CostScheduling config{
	        .enabled = true, .capacity = 2, .read_bytes_per_unit = 1, .cpu_us_per_unit = 1000000, .weights = {}};
	WorkerSlotPool pool(1, config);
	std::string selected;
	auto execute = [&](Job& job, IncrementalSolver&) {
		job.window_reads->queries = 1;
		job.window_reads->bytes = job.id == "heavy" ? 1024 : 1;
		selected = job.id;
		return true;
	};
	auto submit = [&](const std::vector<Job>& jobs) {
		EXPECT_EQ(pool.submit_available(jobs, execute), 1U);
		pool.drain();
		return selected;
	};
	EXPECT_EQ(submit({window("heavy")}), "heavy");
	EXPECT_EQ(submit({window("light")}), "light");
	EXPECT_EQ(submit({window("fresh")}), "fresh");
	EXPECT_EQ(submit({window("heavy"), window("fresh")}), "fresh");
	for (size_t i = 0; i < 24; ++i) {
		const auto next = std::to_string(i);
		EXPECT_EQ(submit({window("heavy"), window(next)}), next);
	}
	// The complete next poll fits the configured budget and no heavy window is running or queued.
	EXPECT_EQ(submit({window("new"), window("fresh")}), "new");
	EXPECT_EQ(submit({window("heavy"), window("other")}), "heavy");
	std::vector<Job> excess{window("a"), window("b"), window("c")};
	EXPECT_THROW(pool.submit_available(excess, execute), Error);
	pool.drain();
}

TEST(WorkerSlotPoolTest, FullDisjointPollPreservesReservationUntilCompletion) {
	using namespace std::chrono_literals;
	std::promise<void> entered;
	std::promise<void> release;
	auto done = release.get_future();
	WorkerSlotPool pool(2, CostScheduling{.enabled = true, .capacity = 2, .weights = {}});
	auto run = [&](Job& job, IncrementalSolver&) {
		job.window_reads->queries = 1;
		job.window_reads->bytes = 1;
		if (job.id == "active") {
			entered.set_value();
			return done.wait_for(5s) == std::future_status::ready;
		}
		return true;
	};
	std::vector<Job> active{window("active")};
	std::vector<Job> next{window("first"), window("second")};
	ASSERT_EQ(pool.submit_available(active, run), 1U);
	ASSERT_EQ(entered.get_future().wait_for(2s), std::future_status::ready);
	EXPECT_EQ(pool.submit_available(next, run), 1U);
	release.set_value();
	pool.drain();
	EXPECT_EQ(pool.confirmed_total(), 2U);
	EXPECT_EQ(pool.consume_usage().read_bytes, 2U);
}

TEST(WorkerSlotPoolTest, TaskCopyFailureDoesNotPoisonRetry) {
	struct Task {
		Task() = default;
		Task(Task&&) = default;
		Task(const Task&) { throw Error("failed task copy"); }
		bool operator()(Job&, IncrementalSolver&) const { return false; }
	};
	WorkerSlotPool pool(1);
	const WorkerSlotPool::Task fail = Task{};
	std::vector<Job> jobs{window("retry")};
	EXPECT_THROW(pool.submit_available(jobs, fail), Error);
	EXPECT_EQ(pool.active_slots(), 0U);
	EXPECT_EQ(pool.submit_available(jobs, [](Job&, IncrementalSolver&) { return true; }), 1U);
	pool.drain();
	EXPECT_EQ(pool.confirmed_total(), 1U);
}

}  // namespace
}  // namespace etrace::causality
