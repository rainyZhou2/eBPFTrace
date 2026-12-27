#include "analysis/counterfactual.h"

#include <algorithm>
#include <cmath>
#include <queue>
#include <string_view>
#include <tuple>

#include "core/causality/facts.h"

namespace etrace::causality {

SimResult simulate_discrete_events(const std::vector<SimTask>& tasks, const std::vector<ResourcePoolSpec>& pools,
                                   size_t target, const std::map<size_t, uint64_t>& reductions) {
	SimResult out;
	if (tasks.empty() || target >= tasks.size()) {
		out.status = "invalid_graph";
		return out;
	}

	using Slots = std::priority_queue<uint64_t, std::vector<uint64_t>, std::greater<>>;
	std::map<std::string, Slots> pool_slots;
	std::map<std::string, size_t> usage;
	for (const auto& task : tasks) {
		++usage[task.resource_pool];
	}
	for (const auto& [index, amount] : reductions) {
		if (index >= tasks.size() || amount > tasks[index].duration_ns) {
			out.status = "invalid_intervention";
			return out;
		}
	}
	for (const auto& p : pools) {
		if (p.name.empty() || p.capacity == 0 || pool_slots.contains(p.name)) {
			out.status = "invalid_resource_capacity";
			return out;
		}
		pool_slots.emplace(p.name,
		                   Slots(std::greater<>{}, std::vector<uint64_t>(std::min(p.capacity, usage[p.name]))));
	}

	std::vector<std::vector<size_t>> dependents(tasks.size());
	std::vector<size_t> pending(tasks.size());
	for (size_t i = 0; i < tasks.size(); ++i) {
		pending[i] = tasks[i].prerequisites.size();
		for (auto p : tasks[i].prerequisites) {
			if (p >= tasks.size()) {
				out.status = "invalid_graph";
				return out;
			}
			dependents[p].push_back(i);
		}
	}

	out.start_ns.assign(tasks.size(), 0);
	out.finish_ns.assign(tasks.size(), 0);
	std::vector<uint64_t> ready_at(tasks.size(), 0);

	struct ReadyItem {
		uint64_t ready_ns;
		uint32_t priority;
		size_t id;
		std::string_view source;
		uint64_t sequence;
		bool operator>(const ReadyItem& o) const {
			if (ready_ns != o.ready_ns) {
				return ready_ns > o.ready_ns;
			}
			if (priority != o.priority) {
				return priority < o.priority;
			}
			return std::tie(source, sequence, id) > std::tie(o.source, o.sequence, o.id);
		}
	};
	std::priority_queue<ReadyItem, std::vector<ReadyItem>, std::greater<>> pq;
	auto enqueue = [&](size_t i) {
		const auto& task = tasks[i];
		pq.push({std::max(ready_at[i], task.release_ns), task.priority, i, task.source, task.sequence});
	};
	for (size_t i = 0; i < tasks.size(); ++i) {
		if (pending[i] == 0) {
			enqueue(i);
		}
	}

	size_t completed = 0;
	while (!pq.empty()) {
		const auto item = pq.top();
		pq.pop();
		const size_t u = item.id;
		uint64_t start = item.ready_ns;

		if (!tasks[u].resource_pool.empty()) {
			auto pit = pool_slots.find(tasks[u].resource_pool);
			if (pit == pool_slots.end()) {
				out.status = "unknown_resource_discipline";
				return out;
			}
			auto& slots = pit->second;
			start = std::max(start, slots.top());
			slots.pop();
		}

		auto red = reductions.find(u);
		const uint64_t dur = tasks[u].duration_ns -
		                     (red == reductions.end() ? 0 : std::min(red->second, tasks[u].duration_ns));
		uint64_t finish;
		if (!add_duration(start, dur, finish)) {
			out.status = "duration_overflow";
			return out;
		}
		out.start_ns[u] = start;
		out.finish_ns[u] = finish;

		if (!tasks[u].resource_pool.empty()) {
			auto& slots = pool_slots[tasks[u].resource_pool];
			slots.push(finish);
		}

		++completed;
		for (auto child : dependents[u]) {
			ready_at[child] = std::max(ready_at[child], finish);
			if (--pending[child] == 0) {
				enqueue(child);
			}
		}
	}

	if (completed != tasks.size()) {
		out.status = "causal_cycle";
		return out;
	}
	out.valid = true;
	out.status = "calibrated_simulation";
	out.makespan_ns = out.finish_ns[target];
	return out;
}

bool validate_baseline_calibration(uint64_t predicted_baseline_ns, const CalibrationCheck& check) {
	if (!check.calibrated || !check.observed_baseline_ns || !std::isfinite(check.max_relative_error) ||
	    check.max_relative_error < 0 || check.max_relative_error > 1) {
		return false;
	}
	const uint64_t obs = *check.observed_baseline_ns;
	if (obs == 0) {
		return predicted_baseline_ns == 0;
	}
	const double err =
	        static_cast<double>(std::max(predicted_baseline_ns, obs) - std::min(predicted_baseline_ns, obs)) /
	        static_cast<double>(obs);
	return err <= check.max_relative_error;
}

}  // namespace etrace::causality
