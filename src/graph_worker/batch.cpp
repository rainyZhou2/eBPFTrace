#include "graph_worker/batch.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <exception>
#include <set>
#include <thread>

#include "storage/causality.h"

namespace etrace::causality {
WorkerBatch::WorkerBatch(size_t concurrency) : solvers_(std::min(concurrency, max_concurrency)) {
	if (!concurrency || concurrency > max_concurrency)
		throw Error("invalid worker task concurrency");
}

size_t WorkerBatch::run(std::stop_token stop, std::span<Job> jobs, const Task& task) {
	if (jobs.empty() || stop.stop_requested())
		return 0;
	const auto count = std::min(solvers_.size(), jobs.size());
	if (count > 1) {
		std::set<std::string_view> ids;
		for (const auto& job : jobs)
			if (job.id.empty() || !ids.insert(job.id).second)
				throw Error("invalid or duplicate diagnosis in batch");
	}
	std::atomic<size_t> next{0};
	std::array<size_t, max_concurrency> published{};
	std::array<std::exception_ptr, max_concurrency> errors;
	auto consume = [&](size_t slot) {
		try {
			while (!stop.stop_requested()) {
				const auto i = next.fetch_add(1);
				if (i >= jobs.size() || stop.stop_requested())
					break;
				if (task(jobs[i], solvers_[slot]))
					++published[slot];
			}
		} catch (...) {
			errors[slot] = std::current_exception();
		}
	};
	{
		std::vector<std::jthread> workers;
		workers.reserve(count - 1);
		for (size_t slot = 1; slot < count; ++slot)
			workers.emplace_back(consume, slot);
		consume(0);
	}
	size_t confirmed = 0;
	for (size_t slot = 0; slot < count; ++slot) {
		if (errors[slot])
			std::rethrow_exception(errors[slot]);
		confirmed += published[slot];
	}
	return confirmed;
}
}  // namespace etrace::causality
