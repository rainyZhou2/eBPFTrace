#include "causality/resource_graph.h"

#include <map>

namespace etrace::causality {
namespace {

bool precedes(const v1::Event& a, const v1::Event& b) {
	if (comparable(a, start(a), b, start(b))) {
		return start(a).raw_ns() < start(b).raw_ns();
	}
	const auto earlier = time_range(start(a));
	const auto later = time_range(start(b));
	return earlier && later && earlier->latest < later->earliest;
}

struct Ownership {
	const v1::Event* latest = nullptr;
	bool ambiguous = false;

	void observe(const v1::Event& event) {
		if (!latest || precedes(*latest, event)) {
			latest = &event;
		} else if (latest != &event && !precedes(event, *latest)) {
			ambiguous = true;
		}
	}
};

}  // namespace

void ResourceGraph::build(const Window& window, size_t edge_limit, const std::set<const v1::Event*>* roots) {
	truncated_ = false;
	adj_.clear();
	has_gaps_ = !window.gaps.empty() || window.incomplete_index;
	edge_count_ = 0;

	std::set<Participant> seen;
	std::vector<Participant> pending;
	auto enqueue = [&](const Participant& actor) {
		if (seen.insert(actor).second)
			pending.push_back(actor);
	};
	if (roots) {
		for (const auto* event : *roots)
			if (event->has_wait() && !event->wait().has_end() && valid(event->actor()))
				enqueue({event->host_id(), key(event->actor())});
		if (pending.empty())
			return;
	}
	std::map<Participant, std::vector<const v1::Event*>> waits;
	std::map<std::pair<std::string_view, ResourceKey>, Ownership> owners;
	for (const auto& [_, ev] : window.events) {
		if (window.interrupted()) {
			truncated_ = has_gaps_ = true;
			return;
		}
		if (valid(ev->actor()) && ev->has_wait() && !ev->wait().has_end() &&
		    ev->wait().outcome() == v1::OUTCOME_UNSPECIFIED) {
			Participant waiter{ev->host_id(), key(ev->actor())};
			waits[waiter].push_back(ev);
			if (!roots)
				enqueue(waiter);
		}
		const auto action = ev->synchronization().action();
		if (!valid(ev->actor()) || ev->synchronization().outcome() != v1::SATISFIED ||
		    (action != v1::Synchronization::ACQUIRE && action != v1::Synchronization::RELEASE)) {
			continue;
		}
		for (const auto& res : ev->resources()) {
			if (res.kind() == "lock") {
				owners[{ev->host_id(), key(res)}].observe(*ev);
			}
		}
	}

	for (size_t i = 0; i < pending.size(); ++i) {
		if (window.interrupted()) {
			truncated_ = has_gaps_ = true;
			return;
		}
		const auto waiter = pending[i];
		for (const auto* ev : waits[waiter]) {
			for (const auto& prereq : ev->wait().prerequisites()) {
				if (edge_count_ >= edge_limit) {
					truncated_ = has_gaps_ = true;
					return;
				}
				const auto rk = key(prereq);
				auto owner = owners.find({ev->host_id(), rk});
				if (owner != owners.end() && !owner->second.ambiguous &&
				    owner->second.latest->synchronization().action() == v1::Synchronization::ACQUIRE) {
					const auto& acquisition = *owner->second.latest;
					const bool complete = ev->wait().mode() == v1::ALL && stable(ev->actor()) &&
					                      stable(acquisition.actor()) &&
					                      has_resource(acquisition, prereq) &&
					                      window.lifecycle_allows(*ev, ev->actor()) &&
					                      window.lifecycle_allows(*ev, prereq) &&
					                      window.lifecycle_allows(acquisition, prereq) &&
					                      window.lifecycle_allows(*ev, acquisition.actor()) &&
					                      precedes(acquisition, *ev);
					adj_[waiter].push_back({{ev->host_id(), key(acquisition.actor())},
					                        complete,
					                        key(ev->id()),
					                        key(acquisition.id())});
				} else {
					adj_[waiter].push_back({{ev->host_id(), rk}, false, key(ev->id()), {}});
				}
				if (roots)
					enqueue(adj_.at(waiter).back().to);
				++edge_count_;
			}
		}
	}
}

std::vector<DeadlockCandidate> ResourceGraph::detect_cycles() const {
	struct Frame {
		Participant node;
		size_t next = 0;
		size_t incomplete = 0;
	};
	std::vector<DeadlockCandidate> out;
	std::map<Participant, size_t> active;
	std::set<Participant> visited;
	std::vector<Frame> stack;
	size_t remaining = adj_.size();
	for (const auto& [node, _] : adj_) {
		if (!visited.insert(node).second) {
			continue;
		}
		stack.push_back({node});
		active.emplace(node, 0);
		while (!stack.empty()) {
			auto& top = stack.back();
			auto it = adj_.find(top.node);
			if (it == adj_.end() || top.next == it->second.size()) {
				active.erase(top.node);
				stack.pop_back();
				continue;
			}
			const auto& edge = it->second[top.next++];
			const auto incomplete = top.incomplete + !edge.complete_identity;
			if (visited.insert(edge.to).second) {
				active.emplace(edge.to, stack.size());
				stack.push_back({edge.to, 0, incomplete});
				continue;
			}
			auto found = active.find(edge.to);
			if (found == active.end()) {
				continue;
			}
			const size_t first = found->second;
			if (stack.size() - first > remaining) {
				continue;
			}
			auto& candidate = out.emplace_back();
			for (size_t i = first; i < stack.size(); ++i) {
				const auto& frame = stack[i];
				const auto& witness = adj_.at(frame.node)[frame.next - 1];
				candidate.cycle.push_back(frame.node.second);
				candidate.evidence.push_back(witness.waiter);
				if (witness.owner.second)
					candidate.evidence.push_back(witness.owner);
			}
			remaining -= candidate.cycle.size();
			candidate.confirmed = !has_gaps_ && incomplete == stack[first].incomplete;
			candidate.reason = candidate.confirmed ? "confirmed_wait_for_cycle"
			                                       : "candidate_cycle_incomplete_evidence";
		}
	}
	return out;
}

}  // namespace etrace::causality
