#include "causality/resource_graph.h"

#include <algorithm>
#include <map>

namespace etrace::causality {

void ResourceGraph::build(const Window& window) {
	adj_.clear();
	has_gaps_ = !window.gaps.empty();
	edge_count_ = 0;

	std::map<ResourceKey, ResourceKey> current_owner;
	for (const auto& [_, ev] : window.events) {
		if (!valid(ev->actor())) {
			continue;
		}
		if (ev->has_synchronization() && ev->synchronization().outcome() == v1::SATISFIED) {
			for (const auto& res : ev->resources()) {
				if (!valid(res)) {
					continue;
				}
				if (ev->synchronization().action() == v1::Synchronization::ACQUIRE) {
					current_owner[key(res)] = key(ev->actor());
				} else if (ev->synchronization().action() == v1::Synchronization::RELEASE) {
					auto it = current_owner.find(key(res));
					if (it != current_owner.end() && it->second == key(ev->actor())) {
						current_owner.erase(it);
					}
				}
			}
		}
	}

	for (const auto& [_, ev] : window.events) {
		if (!valid(ev->actor()) || !ev->has_wait() || ev->wait().has_end()) {
			continue;
		}
		const auto waiter = key(ev->actor());
		for (const auto& prereq : ev->wait().prerequisites()) {
			if (!valid(prereq)) {
				continue;
			}
			const auto rk = key(prereq);
			auto owner_it = current_owner.find(rk);
			if (owner_it != current_owner.end() && owner_it->second != waiter) {
				adj_[waiter].push_back({owner_it->second, stable(ev->actor()) && stable(prereq)});
				++edge_count_;
			} else {
				adj_[waiter].push_back({rk, stable(ev->actor()) && stable(prereq)});
				++edge_count_;
			}
		}
	}
}

std::vector<DeadlockCandidate> ResourceGraph::detect_cycles() const {
	std::vector<DeadlockCandidate> out;
	std::map<ResourceKey, int> color;  // 0=unvisited, 1=visiting, 2=done
	std::vector<ResourceKey> stack;
	std::vector<bool> stack_complete;

	auto dfs = [&](auto& self, const ResourceKey& u) -> void {
		color[u] = 1;
		stack.push_back(u);
		auto it = adj_.find(u);
		if (it != adj_.end()) {
			for (const auto& edge : it->second) {
				const int c = color[edge.to];
				if (c == 0) {
					stack_complete.push_back(edge.complete_identity);
					self(self, edge.to);
					stack_complete.pop_back();
				} else if (c == 1) {
					auto pos = std::find(stack.begin(), stack.end(), edge.to);
					if (pos != stack.end()) {
						DeadlockCandidate cand;
						cand.cycle.assign(pos, stack.end());
						const size_t idx = static_cast<size_t>(pos - stack.begin());
						bool all_complete = !has_gaps_ && edge.complete_identity;
						for (size_t i = idx; i < stack_complete.size(); ++i) {
							all_complete = all_complete && stack_complete[i];
						}
						cand.confirmed = all_complete;
						cand.reason = all_complete ? "confirmed_wait_for_cycle"
						                           : "candidate_cycle_incomplete_evidence";
						out.push_back(std::move(cand));
					}
				}
			}
		}
		stack.pop_back();
		color[u] = 2;
	};

	for (const auto& [node, _] : adj_) {
		if (color[node] == 0) {
			dfs(dfs, node);
		}
	}
	return out;
}

}  // namespace etrace::causality
