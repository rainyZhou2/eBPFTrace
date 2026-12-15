#include "causality/interval_bounds.h"

#include <algorithm>

#include "core/causality/facts.h"

namespace etrace::causality {

BoundedDuration event_duration_bounds(const v1::Event& event) {
	if (event.has_observation() || event.has_capabilities() || event.has_wait() ||
	    event.activity().activity_kind() == "cuda_api") {
		return {0, 0};
	}
	const auto* finish = end(event);
	if (!finish) {
		if (event.has_activity() || event.has_execution() || event.has_gap()) {
			return {0, std::nullopt};
		}
		return {0, 0};
	}
	auto a = time_range(start(event));
	auto b = time_range(*finish);
	if (!elapsed(start(event), *finish) || !a || !b) {
		return {0, std::nullopt};
	}
	if (a->earliest > b->latest) {
		return {0, std::nullopt};
	}
	const uint64_t lower = b->earliest > a->latest ? distance(a->latest, b->earliest) : 0;
	const uint64_t upper = distance(a->earliest, b->latest);
	return {lower, upper};
}

BoundedDuration propagate_dag_bounds(const std::vector<IntervalDagNode>& graph, size_t target) {
	if (graph.empty() || target >= graph.size()) {
		return {0, std::nullopt};
	}
	std::vector<std::vector<size_t>> dependents(graph.size());
	std::vector<size_t> pending(graph.size());
	std::vector<size_t> ready;
	for (size_t i = 0; i < graph.size(); ++i) {
		pending[i] = graph[i].prerequisites.size();
		if (pending[i] == 0) {
			ready.push_back(i);
		}
		for (auto p : graph[i].prerequisites) {
			if (p >= graph.size()) {
				return {0, std::nullopt};
			}
			dependents[p].push_back(i);
		}
	}

	std::vector<BoundedDuration> acc(graph.size(), {0, 0});
	for (size_t i = 0; i < ready.size(); ++i) {
		const size_t u = ready[i];
		for (size_t idx = 0; idx < graph[u].prerequisites.size(); ++idx) {
			const size_t p = graph[u].prerequisites[idx];
			const BoundedDuration sep = idx < graph[u].edge_separations.size()
			                                    ? graph[u].edge_separations[idx]
			                                    : BoundedDuration{0, 0};
			uint64_t cand_lo = 0;
			if (!add_duration(acc[p].lower_ns, sep.lower_ns, cand_lo)) {
				return {0, std::nullopt};
			}
			acc[u].lower_ns = std::max(acc[u].lower_ns, cand_lo);

			if (!acc[p].upper_ns || !sep.upper_ns) {
				acc[u].upper_ns = std::nullopt;
			} else if (acc[u].upper_ns) {
				uint64_t cand_hi = 0;
				if (!add_duration(*acc[p].upper_ns, *sep.upper_ns, cand_hi)) {
					acc[u].upper_ns = std::nullopt;
				} else {
					acc[u].upper_ns = std::max(*acc[u].upper_ns, cand_hi);
				}
			}
		}

		if (!add_duration(acc[u].lower_ns, graph[u].duration.lower_ns, acc[u].lower_ns)) {
			return {0, std::nullopt};
		}
		if (acc[u].upper_ns && graph[u].duration.upper_ns) {
			uint64_t hi = 0;
			if (add_duration(*acc[u].upper_ns, *graph[u].duration.upper_ns, hi)) {
				acc[u].upper_ns = hi;
			} else {
				acc[u].upper_ns = std::nullopt;
			}
		} else {
			acc[u].upper_ns = std::nullopt;
		}

		for (auto child : dependents[u]) {
			if (--pending[child] == 0) {
				ready.push_back(child);
			}
		}
	}
	if (ready.size() != graph.size()) {
		return {0, std::nullopt};
	}
	return acc[target];
}

}  // namespace etrace::causality
