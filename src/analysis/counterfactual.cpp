#include "analysis/counterfactual.h"

#include <algorithm>
#include <cmath>
#include <queue>

namespace etrace::causality {

SimResult simulate_discrete_events(const std::vector<SimTask>& tasks, const std::vector<ResourcePoolSpec>& pools,
                                   size_t target, const std::map<size_t, uint64_t>& reductions) {
	SimResult out;
	if (tasks.empty() || target >= tasks.size()) {
		out.status = "invalid_graph";
		return out;
	}

	std::map<std::string, std::vector<uint64_t>> pool_slots;
	for (const auto& p : pools) {
		if (p.capacity == 0) {
			out.status = "invalid_resource_capacity";
			return out;
		}
		pool_slots[p.name].assign(p.capacity, 0);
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

	// Min-heap by (ready_time, -priority, task_index) for deterministic FIFO/priority tie-breaking.
	struct ReadyItem {
		uint64_t ready_ns;
		uint32_t priority;
		size_t id;
		bool operator>(const ReadyItem& o) const {
			if (ready_ns != o.ready_ns) {
				return ready_ns > o.ready_ns;
			}
			if (priority != o.priority) {
				return priority < o.priority;
			}
			return id > o.id;
		}
	};
	std::priority_queue<ReadyItem, std::vector<ReadyItem>, std::greater<>> pq;
	for (size_t i = 0; i < tasks.size(); ++i) {
		if (pending[i] == 0) {
			pq.push({0, tasks[i].priority, i});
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
			auto earliest_slot = std::min_element(slots.begin(), slots.end());
			start = std::max(start, *earliest_slot);
		}

		auto red = reductions.find(u);
		const uint64_t dur =
		        tasks[u].duration_ns - (red == reductions.end() ? 0 : std::min(red->second, tasks[u].duration_ns));
		const uint64_t finish = start + dur;
		out.start_ns[u] = start;
		out.finish_ns[u] = finish;

		if (!tasks[u].resource_pool.empty()) {
			auto& slots = pool_slots[tasks[u].resource_pool];
			auto earliest_slot = std::min_element(slots.begin(), slots.end());
			*earliest_slot = finish;
		}

		++completed;
		for (auto child : dependents[u]) {
			ready_at[child] = std::max(ready_at[child], finish);
			if (--pending[child] == 0) {
				pq.push({ready_at[child], tasks[child].priority, child});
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
	if (!check.calibrated) {
		return false;
	}
	if (!check.observed_baseline_ns) {
		return true;
	}
	const uint64_t obs = *check.observed_baseline_ns;
	if (obs == 0) {
		return predicted_baseline_ns == 0;
	}
	const double err = std::abs(static_cast<double>(predicted_baseline_ns) - static_cast<double>(obs)) /
	                   static_cast<double>(obs);
	return err <= check.max_relative_error;
}

}  // namespace etrace::causality
