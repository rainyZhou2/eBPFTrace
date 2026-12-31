#include "graph_worker/batch.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <ctime>
#include <exception>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string_view>
#include <thread>
#include <utility>

#include "storage/causality.h"

namespace etrace::causality {
namespace {
constexpr uint64_t weight_scale = 64;
constexpr uint64_t max_units = 1 << 20;

uint64_t units(uint64_t value, uint64_t quantum) {
	return value / quantum + (value % quantum != 0);
}

std::optional<uint64_t> thread_cpu_ns() {
	timespec t{};
	if (::clock_gettime(CLOCK_THREAD_CPUTIME_ID, &t) || t.tv_sec < 0 || t.tv_nsec < 0 || t.tv_nsec >= 1000000000 ||
	    static_cast<uint64_t>(t.tv_sec) > (UINT64_MAX - t.tv_nsec) / 1000000000)
		return {};
	return 1000000000ULL * t.tv_sec + t.tv_nsec;
}

struct Group {
	std::vector<size_t> windows;
	size_t cursor = 0;
	uint64_t weight = 1;
	uint64_t service = 0;
	uint64_t pending = 0;
	uint64_t estimate = weight_scale;
};

struct Ticket {
	size_t index;
	Group* group;
	uint64_t reservation;
};

// One tenant per Worker. The queue borrows a fixed batch until all execution slots have joined.
class FairDispatch {
public:
	FairDispatch(std::span<const Job> jobs, const CostScheduling& options,
	             const std::map<std::string, uint64_t>& debt, DispatchStats& stats)
	    : jobs_(jobs), options_(options), stats_(stats) {
		if (jobs.size() > options.capacity)
			throw Error("worker dispatch capacity exceeded");
		for (size_t i = 0; i < jobs.size(); ++i) {
			const auto& id = jobs[i].request.job_id();
			if (id.empty() || id.size() > 256 || jobs[i].window_reads)
				throw Error("invalid worker accounting scope");
			groups_[id].windows.push_back(i);
		}
		for (const auto& share : options.weights) {
			auto it = groups_.find(share.job);
			if (it != groups_.end())
				it->second.weight = share.weight;
		}
		for (auto& [id, group] : groups_) {
			group.estimate = units(weight_scale, group.weight);
			if (auto it = debt.find(id); it != debt.end())
				group.service = it->second;
		}
	}

	Ticket take(size_t count) {
		std::lock_guard lock(mutex_);
		Group* best = nullptr;
		std::tuple<uint64_t, uint8_t, size_t> first{UINT64_MAX, 1, count};
		for (auto& [_, group] : groups_) {
			if (group.cursor == group.windows.size())
				continue;
			const size_t idx = group.windows[group.cursor];
			const auto& head = jobs_[idx];
			uint64_t discount = 0;
			if (options_.aging_credit_per_second > 0 && head.queued_ns > 0) {
				const uint64_t sec = static_cast<uint64_t>(head.queued_ns) / 1000000000ULL;
				const uint64_t raw_credit = sec > UINT64_MAX / options_.aging_credit_per_second
				                                    ? UINT64_MAX
				                                    : sec * options_.aging_credit_per_second;
				discount = std::min(group.service, raw_credit);
			}
			const uint64_t effective = (group.service - discount) + group.pending;
			const uint8_t rev_rank = (options_.prioritize_first_revision && head.revision <= 1) ? 0 : 1;
			const std::tuple<uint64_t, uint8_t, size_t> candidate{effective, rev_rank, idx};
			if (candidate < first) {
				first = candidate;
				best = &group;
			}
		}
		if (!best)
			return {count, nullptr, 0};
		++best->cursor;
		best->pending += best->estimate;
		return {std::get<2>(first), best, best->estimate};
	}

	void complete(Ticket ticket, const WindowReadUsage& reads, std::optional<uint64_t> start, bool confirmed) {
		const auto end = thread_cpu_ns();
		const bool measured = start && end && *end >= *start;
		const auto cpu = measured ? units(*end - *start, 1000) : 0;
		const bool missing = !reads.queries || reads.missing;
		const auto cost = std::max({uint64_t{1}, units(cpu, options_.cpu_us_per_unit),
		                            units(reads.bytes, options_.read_bytes_per_unit)});
		std::lock_guard lock(mutex_);
		const bool overflow = reads.bytes > UINT64_MAX - stats_.read_bytes;
		stats_.read_bytes = overflow ? UINT64_MAX : stats_.read_bytes + reads.bytes;
		stats_.thread_cpu_us += cpu;
		stats_.missing_cpu += !measured;
		stats_.missing_reads += missing;
		stats_.saturated += overflow || reads.saturated || cost > max_units;
		auto& group = *ticket.group;
		group.pending -= ticket.reservation;
		auto charge = units(std::min(cost, max_units) * weight_scale, group.weight);
		if (missing || !measured || !confirmed)
			charge = std::max(charge, ticket.reservation);
		group.service += charge;
		group.estimate = charge;
	}

	void carry(std::map<std::string, uint64_t>& debt) const {
		uint64_t floor = UINT64_MAX;
		for (const auto& [_, group] : groups_)
			floor = std::min(floor, group.service);
		debt.clear();
		for (const auto& [id, group] : groups_)
			if (group.service > floor)
				debt.emplace(id, std::min(group.service - floor, max_units * weight_scale));
	}

private:
	std::span<const Job> jobs_;
	const CostScheduling& options_;
	DispatchStats& stats_;
	std::mutex mutex_;
	std::map<std::string, Group> groups_;
};
}  // namespace

void CostScheduling::validate() const {
	if (!capacity || capacity > 256 || !read_bytes_per_unit || !cpu_us_per_unit || weights.size() > capacity)
		throw Error("invalid cost scheduling limits");
	std::set<std::string_view> seen;
	for (const auto& entry : weights)
		if (entry.job.empty() || entry.job.size() > 256 || !entry.weight || entry.weight > weight_scale ||
		    !seen.emplace(entry.job).second)
			throw Error("invalid or duplicate worker job weight");
}

WorkerBatch::WorkerBatch(size_t concurrency, CostScheduling options)
    : solvers_(std::min(concurrency, max_concurrency)), options_(std::move(options)) {
	if (!concurrency || concurrency > max_concurrency)
		throw Error("invalid worker task concurrency");
	options_.validate();
}

size_t WorkerBatch::run(std::stop_token stop, std::span<Job> jobs, const Task& task) {
	usage_ = {};
	if (jobs.empty() || stop.stop_requested())
		return 0;
	const auto count = std::min(solvers_.size(), jobs.size());
	std::optional<FairDispatch> fair;
	if (options_.enabled)
		fair.emplace(jobs, options_, debt_, usage_);
	if (count > 1 || fair) {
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
				const auto ticket =
				        fair ? fair->take(jobs.size()) : Ticket{next.fetch_add(1), nullptr, 0};
				if (ticket.index >= jobs.size() || stop.stop_requested())
					break;
				auto& job = jobs[ticket.index];
				std::optional<uint64_t> start;
				std::shared_ptr<WindowReadUsage> reads;
				if (fair) {
					reads = std::make_shared<WindowReadUsage>();
					job.window_reads = reads;
					start = thread_cpu_ns();
				}
				bool confirmed = false;
				try {
					confirmed = task(job, solvers_[slot]);
					if (confirmed)
						++published[slot];
				} catch (...) {
					errors[slot] = std::current_exception();
				}
				if (fair) {
					job.window_reads.reset();
					fair->complete(ticket, *reads, start, confirmed);
				}
				if (errors[slot])
					break;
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
	if (fair)
		fair->carry(debt_);
	size_t confirmed = 0;
	for (size_t slot = 0; slot < count; ++slot) {
		if (errors[slot])
			std::rethrow_exception(errors[slot]);
		confirmed += published[slot];
	}
	return confirmed;
}
}  // namespace etrace::causality
