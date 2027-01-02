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

struct WorkerSlotPool::InflightItem {
	Job job;
	Task task;
	std::string group_id;
	uint64_t weight = 1;
	uint64_t reservation = 0;
};

WorkerSlotPool::WorkerSlotPool(size_t concurrency, CostScheduling options)
    : solvers_(std::min(concurrency, WorkerBatch::max_concurrency)), options_(std::move(options)) {
	if (!concurrency || concurrency > WorkerBatch::max_concurrency)
		throw Error("invalid worker task concurrency");
	options_.validate();
	threads_.reserve(solvers_.size());
	for (size_t slot = 0; slot < solvers_.size(); ++slot) {
		threads_.emplace_back([this, slot](std::stop_token st) { worker_loop(st, slot); });
	}
}

WorkerSlotPool::~WorkerSlotPool() {
	{
		std::lock_guard lock(mu_);
		closing_ = true;
	}
	for (auto& t : threads_) {
		t.request_stop();
	}
	work_cv_.notify_all();
	idle_cv_.notify_all();
}

void WorkerSlotPool::prepare_accounts_locked(std::span<const Job> candidates) {
	// Never evict a reservation or a visible job's service debt. At most one extra account
	// per busy slot can survive a completely disjoint poll.
	std::set<std::string_view> visible;
	for (const auto& job : candidates) {
		const auto& group = job.request.job_id();
		if (group.empty() || group.size() > 256 || job.window_reads)
			throw Error("invalid worker accounting scope");
		visible.emplace(group);
	}
	size_t missing = 0;
	for (const auto& group : visible)
		missing += !accounts_.contains(group);
	if (accounts_.size() + missing > options_.capacity) {
		std::vector<decltype(accounts_)::iterator> idle;
		for (auto it = accounts_.begin(); it != accounts_.end(); ++it) {
			if (!it->second.pending && !visible.contains(it->first))
				idle.push_back(it);
		}
		std::stable_sort(idle.begin(), idle.end(),
		                 [](auto a, auto b) { return a->second.debt < b->second.debt; });
		for (auto it : idle) {
			if (accounts_.size() + missing <= options_.capacity)
				break;
			accounts_.erase(it);
		}
	}
	for (const auto& group : visible)
		accounts_.try_emplace(std::string(group));
}

size_t WorkerSlotPool::submit_available(std::span<const Job> candidates, const Task& task) {
	if (options_.enabled && candidates.size() > options_.capacity)
		throw Error("worker dispatch capacity exceeded");
	if (candidates.empty()) {
		return 0;
	}
	size_t admitted = 0;
	{
		std::lock_guard lock(mu_);
		if (closing_ || active_or_queued_ >= solvers_.size()) {
			return 0;
		}
		if (options_.enabled)
			prepare_accounts_locked(candidates);
		std::map<std::string, uint64_t> weight_by_job;
		for (const auto& share : options_.weights) {
			weight_by_job.emplace(share.job, share.weight);
		}
		std::vector<size_t> order;
		order.reserve(candidates.size());
		for (size_t i = 0; i < candidates.size(); ++i) {
			const auto& c = candidates[i];
			if (c.id.empty() || inflight_.contains({c.id, c.revision})) {
				continue;
			}
			order.push_back(i);
		}
		if (options_.enabled && order.size() > 1) {
			std::sort(order.begin(), order.end(), [&](size_t a, size_t b) {
				auto rank_of = [&](size_t idx) {
					const auto& j = candidates[idx];
					const auto& gid = j.request.job_id();
					const auto& account = accounts_.at(gid);
					const auto svc = account.debt;
					const auto pend = account.pending;
					uint64_t discount = 0;
					if (options_.aging_credit_per_second > 0 && j.queued_ns > 0) {
						const uint64_t sec = static_cast<uint64_t>(j.queued_ns) / 1000000000ULL;
						const uint64_t raw = sec > UINT64_MAX / options_.aging_credit_per_second
						                             ? UINT64_MAX
						                             : sec * options_.aging_credit_per_second;
						discount = std::min(svc, raw);
					}
					const uint8_t rev_rank =
					        (options_.prioritize_first_revision && j.revision <= 1) ? 0 : 1;
					return std::tuple<uint64_t, uint8_t, size_t>{(svc - discount) + pend, rev_rank,
					                                             idx};
				};
				return rank_of(a) < rank_of(b);
			});
		}
		for (size_t idx : order) {
			if (active_or_queued_ >= solvers_.size()) {
				break;
			}
			const auto& src = candidates[idx];
			auto item = std::make_shared<InflightItem>();
			item->job = src;
			item->task = task;
			if (options_.enabled) {
				item->group_id = src.request.job_id();
				const auto wit = weight_by_job.find(item->group_id);
				item->weight = wit != weight_by_job.end() ? wit->second : 1;
				const auto estimate = accounts_.at(item->group_id).estimate;
				item->reservation = estimate ? estimate : units(weight_scale, item->weight);
				item->job.window_reads = std::make_shared<WindowReadUsage>();
			}
			const auto [inserted, fresh] = inflight_.emplace(src.id, src.revision);
			if (!fresh)
				continue;
			try {
				ready_.push_back(item);
			} catch (...) {
				inflight_.erase(inserted);
				throw;
			}
			if (options_.enabled)
				accounts_.at(item->group_id).pending += item->reservation;
			++active_or_queued_;
			++admitted;
			work_cv_.notify_one();
		}
	}
	return admitted;
}

void WorkerSlotPool::worker_loop(std::stop_token stop, size_t slot) {
	while (!stop.stop_requested()) {
		std::shared_ptr<InflightItem> item;
		{
			std::unique_lock lock(mu_);
			work_cv_.wait(lock, stop, [&] { return closing_ || !ready_.empty(); });
			if (stop.stop_requested() || (closing_ && ready_.empty())) {
				break;
			}
			if (ready_.empty()) {
				continue;
			}
			item = std::move(ready_.front());
			ready_.pop_front();
		}

		std::optional<uint64_t> start_cpu;
		const auto reads = item->job.window_reads;
		if (options_.enabled)
			start_cpu = thread_cpu_ns();
		bool confirmed = false;
		try {
			confirmed = item->task(item->job, solvers_[slot]);
		} catch (...) {
			confirmed = false;
		}
		if (options_.enabled) {
			item->job.window_reads.reset();
		}
		std::optional<uint64_t> end_cpu;
		if (options_.enabled)
			end_cpu = thread_cpu_ns();

		bool became_idle = false;
		{
			std::lock_guard lock(mu_);
			if (confirmed) {
				++confirmed_total_;
			}
			if (options_.enabled && reads) {
				const bool measured = start_cpu && end_cpu && *end_cpu >= *start_cpu;
				const auto cpu = measured ? units(*end_cpu - *start_cpu, 1000) : 0;
				const bool missing = !reads->queries || reads->missing;
				const auto cost = std::max({uint64_t{1}, units(cpu, options_.cpu_us_per_unit),
				                            units(reads->bytes, options_.read_bytes_per_unit)});
				const bool overflow = reads->bytes > UINT64_MAX - usage_.read_bytes;
				usage_.read_bytes = overflow ? UINT64_MAX : usage_.read_bytes + reads->bytes;
				usage_.thread_cpu_us += cpu;
				usage_.missing_cpu += !measured;
				usage_.missing_reads += missing;
				usage_.saturated += overflow || reads->saturated || cost > max_units;
				auto& account = accounts_.at(item->group_id);
				auto& pend = account.pending;
				pend = pend >= item->reservation ? pend - item->reservation : 0;
				auto charge = units(std::min(cost, max_units) * weight_scale, item->weight);
				if (missing || !measured || !confirmed) {
					charge = std::max(charge, item->reservation);
				}
				auto& svc = account.debt;
				svc = std::min(svc + charge, max_units * weight_scale);
				account.estimate = charge;
				if (accounts_.size() > 1) {
					uint64_t floor = UINT64_MAX;
					for (const auto& [_, val] : accounts_) {
						floor = std::min(floor, val.debt);
					}
					if (floor > 0) {
						for (auto& [_, val] : accounts_) {
							val.debt -= floor;
						}
					}
				}
			}
			inflight_.erase({item->job.id, item->job.revision});
			if (active_or_queued_ > 0) {
				--active_or_queued_;
			}
			became_idle = (active_or_queued_ == 0);
		}
		if (became_idle) {
			idle_cv_.notify_all();
		}
	}
}

void WorkerSlotPool::drain(std::stop_token stop) {
	std::unique_lock lock(mu_);
	idle_cv_.wait(lock, stop, [&] { return active_or_queued_ == 0; });
}

DispatchStats WorkerSlotPool::consume_usage() {
	std::lock_guard lock(mu_);
	return std::exchange(usage_, DispatchStats{});
}

size_t WorkerSlotPool::confirmed_total() const {
	std::lock_guard lock(mu_);
	return confirmed_total_;
}

size_t WorkerSlotPool::active_slots() const {
	std::lock_guard lock(mu_);
	return active_or_queued_;
}

}  // namespace etrace::causality
