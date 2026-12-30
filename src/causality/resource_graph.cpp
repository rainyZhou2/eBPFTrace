#include "causality/resource_graph.h"

#include "causality/partition/components.h"

#include <algorithm>
#include <map>

namespace etrace::causality {
namespace {

bool precedes(const v1::Event& a, const v1::Event& b) {
	if (comparable(a, start(a), b, start(b)))
		return start(a).raw_ns() < start(b).raw_ns();
	const auto earlier = time_range(start(a));
	const auto later = time_range(start(b));
	return earlier && later && earlier->latest < later->earliest;
}

bool global_permit(const v1::Event& event, const v1::Identity& resource) {
	return (resource.kind() == "exclusive_slot" || resource.kind() == "exclusive_lease") && stable(resource) &&
	       !event.job_id().empty() && resource.scope() == event.job_id();
}

std::string_view ownership_scope(const v1::Event& event, const v1::Identity& resource) {
	if (global_permit(event, resource))
		return {};
	return event.host_id();
}

struct Lifetime {
	const v1::Event* created = nullptr;
	bool closed = false;

	void observe(const v1::Event& event) {
		if (event.lifecycle().action() != v1::ResourceLifecycle::CREATE || created)
			closed = true;
		else
			created = &event;
	}
};

struct Ownership {
	std::vector<const v1::Event*> history;
	const v1::Event* acquired = nullptr;
	int64_t until = INT64_MAX;
	bool ambiguous = false;

	// A renewal can prolong an existing hold, but it cannot bridge a gap or
	// change the holder. A grant after expiry starts a separate interval.
	void resolve(std::map<EventKey, std::vector<EventKey>>& renewals) {
		std::ranges::sort(history, {}, [](const auto* event) { return event->stamp().normalized_ns(); });
		const v1::Event* previous = nullptr;
		for (const auto* event : history) {
			const auto t = time_range(start(*event));
			if (!t || (previous && !precedes(*previous, *event))) {
				ambiguous = true;
				return;
			}
			previous = event;
			const auto& sync = event->synchronization();
			const bool same = acquired && acquired->host_id() == event->host_id() &&
			                  key(acquired->actor()) == key(event->actor());
			if (sync.action() == v1::Synchronization::RELEASE) {
				if (acquired && !same)
					ambiguous = true;
				acquired = nullptr;
				continue;
			}
			if (!acquired || until <= t->earliest) {
				if (sync.matched_operation() == "permit_renewal")
					ambiguous = true;
				acquired = event;
			} else {
				if (!same || t->latest >= until || !sync.has_lease_until_ns() ||
				    sync.lease_until_ns() <= until)
					ambiguous = true;
				renewals[key(acquired->id())].push_back(key(event->id()));
			}
			until = sync.has_lease_until_ns() ? sync.lease_until_ns() : INT64_MAX;
			if (until <= t->latest)
				ambiguous = true;
		}
	}
};

size_t required(const v1::WaitCondition& wait) {
	if (wait.mode() == v1::ALL)
		return wait.prerequisites_size();
	return wait.mode() == v1::ANY ? 1U : wait.quorum();
}

bool well_formed(const v1::WaitCondition& wait) {
	std::set<ResourceKey> distinct;
	for (const auto& resource : wait.prerequisites())
		if (!stable(resource) || !distinct.insert(key(resource)).second)
			return false;
	if (wait.mode() == v1::ALL)
		return !wait.has_quorum();
	if (!wait.alternatives_complete())
		return false;
	return (wait.mode() == v1::ANY && !wait.has_quorum()) ||
	       (wait.mode() == v1::QUORUM && wait.quorum() && wait.quorum() <= distinct.size());
}

}  // namespace

void ResourceGraph::build(const Window& window, size_t edge_limit, const std::set<const v1::Event*>* roots) {
	truncated_ = false;
	adj_.clear();
	renewals_.clear();
	has_gaps_ = !window.gaps.empty() || window.incomplete_index;
	edge_count_ = 0;

	Members seen;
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
	std::set<std::pair<Participant, std::string_view>> finished;
	std::map<Participant, Ownership> owners;
	std::map<Participant, Lifetime> lifetimes;
	auto alive = [&](const v1::Event& e, const v1::Identity& id) {
		auto it = lifetimes.find({ownership_scope(e, id), key(id)});
		if (it != lifetimes.end() &&
		    (it->second.closed || (it->second.created && !precedes(*it->second.created, e))))
			return false;
		return window.lifecycle_allows(e, id);
	};
	size_t history_limit = window.candidate_limit();
	for (const auto& [_, ev] : window.events) {
		if (window.interrupted()) {
			truncated_ = has_gaps_ = true;
			return;
		}
		if (valid(ev->actor()) && ev->has_wait()) {
			Participant waiter{ev->host_id(), key(ev->actor())};
			if (!ev->wait().has_end() && ev->wait().outcome() == v1::OUTCOME_UNSPECIFIED) {
				waits[waiter].push_back(ev);
				if (!roots)
					enqueue(waiter);
			} else if (!ev->wait().wait_id().empty()) {
				finished.emplace(waiter, ev->wait().wait_id());
			}
		}
		if (ev->has_lifecycle()) {
			const auto& resource = ev->lifecycle().resource();
			lifetimes[{ownership_scope(*ev, resource), key(resource)}].observe(*ev);
		}
		const auto action = ev->synchronization().action();
		if (ev->synchronization().outcome() != v1::SATISFIED ||
		    (action != v1::Synchronization::ACQUIRE && action != v1::Synchronization::RELEASE))
			continue;
		for (const auto& res : ev->resources()) {
			if (res.kind() != "lock" && res.kind() != "mutex" && res.kind() != "exclusive_lease" &&
			    res.kind() != "exclusive_slot")
				continue;
			if (!history_limit || !window.scan_candidates()) {
				truncated_ = has_gaps_ = true;
				return;
			}
			--history_limit;
			auto& owner = owners[{ownership_scope(*ev, res), key(res)}];
			if (!stable(res) || !stable(ev->actor()) || !window.contains_interval(*ev) ||
			    (res.kind() == "exclusive_lease" && action == v1::Synchronization::ACQUIRE &&
			     !ev->synchronization().has_lease_until_ns()))
				owner.ambiguous = true;
			owner.history.push_back(ev);
		}
	}
	for (auto& [_, owner] : owners)
		owner.resolve(renewals_);

	for (size_t i = 0; i < pending.size(); ++i) {
		if (window.interrupted()) {
			truncated_ = has_gaps_ = true;
			return;
		}
		const auto waiter = pending[i];
		auto& open = waits[waiter];
		std::erase_if(open, [&](const auto* e) { return finished.contains({waiter, e->wait().wait_id()}); });
		for (const auto* ev : open) {
			const bool eligible = open.size() == 1 && stable(ev->actor()) &&
			                      window.contains_interval(*ev) && alive(*ev, ev->actor()) &&
			                      well_formed(ev->wait()) && !ev->wait().has_timeout_ns();
			for (const auto& prereq : ev->wait().prerequisites()) {
				if (edge_count_ >= edge_limit || !window.scan_candidates()) {
					truncated_ = has_gaps_ = true;
					return;
				}
				const auto rk = key(prereq);
				auto owner = owners.find({ownership_scope(*ev, prereq), rk});
				if (owner != owners.end() && owner->second.acquired) {
					const auto& acquisition = *owner->second.acquired;
					const bool same_domain =
					        acquisition.host_id() == ev->host_id() ||
					        (acquisition.job_id() == ev->job_id() &&
					         ev->actor().scope() == ev->host_id() &&
					         acquisition.actor().scope() == acquisition.host_id() &&
					         !window.externally_sliced && !window.incomplete_candidates);
					const bool complete = eligible && same_domain && !owner->second.ambiguous &&
					                      owner->second.until >= window.end_ns() &&
					                      has_resource(acquisition, prereq) && alive(*ev, prereq) &&
					                      alive(acquisition, prereq) &&
					                      alive(acquisition, acquisition.actor()) &&
					                      precedes(acquisition, *ev);
					adj_[waiter].push_back({{acquisition.host_id(), key(acquisition.actor())},
					                        complete,
					                        key(ev->id()),
					                        key(acquisition.id()),
					                        &ev->wait()});
				} else {
					adj_[waiter].push_back(
					        {{ev->host_id(), rk}, false, key(ev->id()), {}, &ev->wait()});
				}
				if (roots)
					enqueue(adj_.at(waiter).back().to);
				++edge_count_;
			}
		}
	}
}

// For an N-way wait requiring K permits, N-K+1 unavailable permits suffice
// to block it. Propagate every possible exit once, including missing owners.
ResourceGraph::Members ResourceGraph::blocked_actors() const {
	std::map<Participant, std::vector<Participant>> dependents;
	std::map<Participant, size_t> deficit;
	std::vector<Participant> exits;
	Members blocked;
	for (const auto& [actor, branches] : adj_) {
		size_t available = 0;
		for (const auto& branch : branches) {
			if (branch.complete_identity && adj_.contains(branch.to))
				dependents[branch.to].push_back(actor);
			else
				++available;
		}
		const auto need = required(*branches.front().condition);
		if (available >= need || available == branches.size())
			exits.push_back(actor);
		else {
			deficit[actor] = need - available;
			blocked.insert(actor);
		}
	}
	for (size_t i = 0; i < exits.size(); ++i) {
		for (const auto& actor : dependents[exits[i]]) {
			if (blocked.contains(actor) && --deficit.at(actor) == 0) {
				blocked.erase(actor);
				exits.push_back(actor);
			}
		}
	}
	return blocked;
}

// Two iterative passes keep work linear in the indexed transitions even for
// overlapping cycles with exponentially many different simple paths.
std::vector<ResourceGraph::Component> ResourceGraph::components(const Members& nodes, bool verified,
                                                                size_t shards) const {
	if (shards) {
		Component actors(nodes.begin(), nodes.end());
		std::map<Participant, size_t> indices;
		for (size_t i = 0; i < actors.size(); ++i)
			indices.emplace(actors[i], i);
		partition::Adjacency graph(actors.size());
		for (size_t i = 0; i < actors.size(); ++i)
			for (const auto& edge : adj_.at(actors[i])) {
				auto found = indices.find(edge.to);
				if (found != indices.end() && (!verified || edge.complete_identity))
					graph[i].push_back(found->second);
			}
		std::vector<Component> result;
		for (const auto& group : partition::cycles(graph, shards)) {
			auto& component = result.emplace_back();
			for (auto i : group)
				component.push_back(actors[i]);
		}
		return result;
	}
	struct Frame {
		Participant node;
		size_t next = 0;
	};
	std::map<Participant, Component> reverse;
	Members seen;
	Component finished;
	std::vector<Frame> stack;
	for (const auto& node : nodes) {
		if (!seen.insert(node).second)
			continue;
		stack.push_back({node});
		while (!stack.empty()) {
			auto& current = stack.back();
			const auto& edges = adj_.at(current.node);
			if (current.next == edges.size()) {
				finished.push_back(current.node);
				stack.pop_back();
				continue;
			}
			const auto& edge = edges[current.next++];
			if (!nodes.contains(edge.to) || (verified && !edge.complete_identity))
				continue;
			reverse[edge.to].push_back(current.node);
			if (seen.insert(edge.to).second)
				stack.push_back({edge.to});
		}
	}
	seen.clear();
	std::vector<Component> result;
	for (auto root = finished.rbegin(); root != finished.rend(); ++root) {
		if (!seen.insert(*root).second)
			continue;
		Component component{*root};
		for (size_t i = 0; i < component.size(); ++i)
			for (const auto& peer : reverse[component[i]])
				if (seen.insert(peer).second)
					component.push_back(peer);
		if (component.size() > 1 || std::ranges::find(reverse[*root], *root) != reverse[*root].end())
			result.push_back(std::move(component));
	}
	return result;
}

DeadlockCandidate ResourceGraph::describe(const Component& component, bool verified) const {
	DeadlockCandidate candidate;
	const Members members(component.begin(), component.end());
	bool timeout = false, alternative = false;
	std::set<EventKey> evidence;
	for (const auto& actor : members) {
		const auto& edges = adj_.at(actor);
		const auto& condition = *edges.front().condition;
		size_t available = 0;
		candidate.cycle.push_back(actor.second);
		for (const auto& edge : edges) {
			timeout |= edge.condition->has_timeout_ns();
			if (!members.contains(edge.to)) {
				++available;
				continue;
			}
			if (!edge.complete_identity && verified) {
				++available;
				continue;
			}
			evidence.insert(edge.waiter);
			if (edge.owner.second && evidence.insert(edge.owner).second) {
				auto extended = renewals_.find(edge.owner);
				if (extended != renewals_.end())
					evidence.insert(extended->second.begin(), extended->second.end());
			}
		}
		alternative |= required(condition) && available >= required(condition);
	}
	candidate.evidence.assign(evidence.begin(), evidence.end());
	candidate.confirmed = verified && !alternative && !timeout && !has_gaps_;
	candidate.reason = timeout               ? "timeout_exit"
	                   : alternative         ? "alternative_exit"
	                   : candidate.confirmed ? "confirmed_wait_for_cycle"
	                                         : "candidate_cycle_incomplete_evidence";
	return candidate;
}

std::vector<DeadlockCandidate> ResourceGraph::detect_cycles(size_t shards) const {
	std::vector<DeadlockCandidate> out;
	Members all, proved;
	for (const auto& [actor, _] : adj_)
		all.insert(actor);
	if (!has_gaps_) {
		for (const auto& component : components(blocked_actors(), true, shards)) {
			auto candidate = describe(component, true);
			if (candidate.confirmed) {
				proved.insert(component.begin(), component.end());
				out.push_back(std::move(candidate));
			}
		}
	}
	for (const auto& component : components(all, false, shards)) {
		if (!std::ranges::any_of(component, [&](const auto& actor) { return proved.contains(actor); }))
			out.push_back(describe(component, false));
	}
	return out;
}

}  // namespace etrace::causality
