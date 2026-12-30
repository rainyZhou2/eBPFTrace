#include "causality/impact_delay.h"
#include "analysis/counterfactual.h"
#include "analysis/storage_io.h"
#include "causality/replay_evidence.h"
#include "platform/hex.h"

namespace etrace::causality::detail {
namespace {
using IO = v1::StorageIO;
bool exact(const v1::ClockStamp& s) {
	auto t = time_range(s);
	return t && t->earliest == t->latest;
}

bool verified_winners(const Window& window, const v1::Event& event, v1::ImpactTarget& target) {
	const auto& io = event.storage_io();
	const auto& gate = io.replay_gate();
	if (!measured_exit(gate) || gate.candidates_size() < io.accepted_size() || window.incomplete_candidates)
		return false;
	std::set<EventKey> winners;
	for (const auto& id : io.accepted())
		winners.insert(key(id));
	std::set<ResourceKey> targets;
	std::set<std::string_view> fragments;
	int64_t latest = INT64_MIN, earliest = INT64_MAX;
	const v1::Event* alternative = nullptr;
	std::set<std::string> reasons;
	for (const auto& id : gate.candidates()) {
		if (!window.scan_candidates())
			return false;
		const auto* ack = window.find_event(key(id));
		if (!ack || !equivalent_ack(window, *ack, event) || !exact(ack->stamp()) ||
		    !targets.insert(key(ack->storage_io().target())).second ||
		    storage_dependencies(window, *ack, reasons).empty())
			return false;
		const auto& fragment = ack->storage_io().fragment_id();
		if (io.acknowledgement() == v1::QUORUM && (fragment.empty() || !fragments.insert(fragment).second))
			return false;
		if (winners.erase(key(id)))
			latest = std::max(latest, ack->stamp().normalized_ns());
		else if (!alternative || earliest > ack->stamp().normalized_ns()) {
			earliest = ack->stamp().normalized_ns();
			alternative = ack;
		}
	}
	if (alternative && latest >= earliest) {
		*target.add_contradicting_refs() = alternative->id();
		return false;
	}
	if (gate.has_cancellation_barrier_ns() &&
	    (!exact(event.stamp()) || latest > event.stamp().normalized_ns() ||
	     distance(latest, event.stamp().normalized_ns()) != gate.cancellation_barrier_ns()))
		return false;
	return reasons.empty() && winners.empty();
}

bool verified_wait(const Solved& result, const Window& window, size_t child, v1::ImpactTarget& target) {
	const auto& event = *result.events[child];
	const auto& wait = event.wait();
	const auto& gate = wait.replay_gate();
	const auto& accepted = result.graph[child].prerequisites;
	const size_t required = wait.mode() == v1::ANY ? 1 : wait.quorum();
	if (!required || accepted.size() != required || !measured_exit(gate) ||
	    (wait.has_timeout_ns() &&
	     (!exact(event.stamp()) || event.stamp().normalized_ns() > wait.end().normalized_ns() ||
	      distance(event.stamp().normalized_ns(), wait.end().normalized_ns()) >= wait.timeout_ns())) ||
	    wait.completion_relation() != v1::EXECUTION_ORDER || wait.outcome() != v1::SATISFIED ||
	    gate.candidates_size() != wait.prerequisites_size() || !exact(wait.end()) || window.incomplete_candidates)
		return false;
	std::set<ResourceKey> fences;
	for (auto& fence : wait.prerequisites())
		if (!stable(fence) || fence.kind() != "execution_fence" || !fences.insert(key(fence)).second)
			return false;
	std::set<size_t> winners(accepted.begin(), accepted.end());
	int64_t latest = INT64_MIN;
	const v1::Event* alternative = nullptr;
	for (const auto& ref : gate.candidates()) {
		if (!window.scan_candidates())
			return false;
		const auto* e = window.find_event(key(ref));
		if (!e || e->host_id() != event.host_id() || e->job_id() != event.job_id() ||
		    !window.contains_interval(*e) || e->has_replay_resource() || e->replay_release_ns() ||
		    e->execution().kind() != v1::RESOURCE_SERVICE || !e->execution().predecessors_complete() ||
		    !exact(e->stamp()) || !exact(e->execution().end()) ||
		    e->stamp().normalized_ns() != event.stamp().normalized_ns())
			return false;
		const auto& finish = e->execution().end();
		const auto duration = elapsed(e->stamp(), finish);
		if (!duration || !*duration ||
		    *duration != distance(e->stamp().normalized_ns(), finish.normalized_ns()))
			return false;
		bool matched = false;
		for (auto& resource : e->resources()) {
			if (resource.kind() != "execution_fence")
				continue;
			if (matched || !fences.erase(key(resource)) || !has_resource(event, resource) ||
			    !window.lifecycle_allows(*e, resource) || !window.lifecycle_allows(event, resource))
				return false;
			matched = true;
		}
		if (!matched)
			return false;
		auto pos = result.positions.find(key(ref));
		if (pos != result.positions.end() && winners.erase(pos->second))
			latest = std::max(latest, finish.normalized_ns());
		else if (!alternative || finish.normalized_ns() < alternative->execution().end().normalized_ns())
			alternative = e;
	}
	if (alternative && alternative->execution().end().normalized_ns() <= latest) {
		*target.add_contradicting_refs() = alternative->id();
		return false;
	}
	return winners.empty() && fences.empty() && latest <= wait.end().normalized_ns() &&
	       distance(latest, wait.end().normalized_ns()) == gate.cancellation_barrier_ns();
}

const v1::ControlGroup& controls(const v1::Event& e) {
	return e.has_storage_io() ? e.storage_io().controls() : e.delay_controls();
}

const v1::StorageIO* retry(const Window& window, const v1::Event& e) {
	const v1::Event* dispatch = &e;
	const auto& io = e.storage_io();
	if (io.accepted_size() == 1) {
		dispatch = window.find_event(key(io.accepted(0)));
		if (!dispatch || dispatch->storage_io().phase() != IO::DEVICE_QUEUE ||
		    !storage_binding(window, *dispatch, e, io.target()))
			return nullptr;
	}
	const auto& attempt = dispatch->storage_io();
	if (!attempt.has_retry_after())
		return nullptr;
	std::set<std::string> reasons;
	if (storage_dependencies(window, *dispatch, reasons).size() != 1 || !reasons.empty())
		return nullptr;
	return &attempt;
}

bool comparable_control(const Window& window, const v1::Event& seed, const v1::Event& e) {
	const auto& a = seed.storage_io();
	const auto& b = e.storage_io();
	if (b.phase() != IO::DEVICE_SERVICE || !exact(e.stamp()) || !exact(b.end()) || b.outcome() != v1::SATISFIED ||
	    !b.actual_hit() || b.attempt() != a.attempt() || a.request_id() == b.request_id() ||
	    a.operation() != b.operation() || a.length() != b.length() || a.cluster() != b.cluster() ||
	    a.require_topology() != b.require_topology() || a.placement_version() != b.placement_version() ||
	    a.snapshot_ref() != b.snapshot_ref() || a.controls().context_digest() != b.controls().context_digest() ||
	    b.device().kind() != a.device().kind())
		return false;
	if (a.attempt() > 1) {
		const auto* left = retry(window, seed);
		const auto* right = retry(window, e);
		if (!left || !right || left->phase() != right->phase() || left->backoff_ns() != right->backoff_ns() ||
		    key(left->retry_after()) == key(right->retry_after()))
			return false;
		const auto* failed = window.find_event(key(left->retry_after()));
		const auto* reference = window.find_event(key(right->retry_after()));
		if (!failed || !reference || failed->storage_io().outcome() != reference->storage_io().outcome())
			return false;
	}
	std::set<std::string> reasons;
	storage_dependencies(window, e, reasons);
	return reasons.empty();
}
const v1::Identity* resource_of(const v1::Event& e, std::string_view kind) {
	if (e.has_storage_io())
		return kind == "storage_target" ? &e.storage_io().target() : &e.storage_io().device();
	const v1::Identity* found = nullptr;
	for (auto& r : e.resources())
		if (r.kind() == kind && stable(r) && r.scope() == e.host_id()) {
			if (found)
				return nullptr;
			found = &r;
		}
	return found;
}

bool equivalent(const Window& window, const v1::Event& a, const v1::Event& b) {
	if (a.has_storage_io())
		return comparable_control(window, a, b);
	return a.provider() == b.provider() && a.payload_case() == b.payload_case() &&
	       a.execution().kind() == b.execution().kind() &&
	       a.activity().activity_kind() == b.activity().activity_kind() &&
	       (b.execution().predecessors_complete() || b.activity().predecessors_complete()) &&
	       b.delay_controls().context_digest() == a.delay_controls().context_digest() &&
	       window.contains_interval(b) && !window.gaps.contains(b.id().source_instance());
}

std::optional<int64_t> completion(const Solved& result, const Window& window, size_t index) {
	if (index < result.events.size()) {
		const auto& when = dependency_time(*result.events[index], true);
		if (exact(when))
			return when.normalized_ns();
		return {};
	}
	const auto& gate = result.diagnosis.aggregate_nodes(static_cast<int>(index - result.events.size()));
	if (!gate.complete() || !gate.has_maximum_ready_ns() || !gate.has_upper_ready_ns() ||
	    gate.maximum_ready_ns() != gate.upper_ready_ns() || !gate.missing_ranks().empty() ||
	    !gate.failed_ranks().empty() || gate.members().empty() ||
	    result.graph[index].prerequisites.size() != static_cast<size_t>(gate.members_size()))
		return {};
	const size_t threshold = gate.predicate() == v1::ALL      ? static_cast<size_t>(gate.members_size())
	                         : gate.predicate() == v1::ANY    ? 1
	                         : gate.predicate() == v1::QUORUM ? gate.quorum()
	                                                          : 0;
	if (!threshold || threshold > static_cast<size_t>(gate.members_size()))
		return {};
	std::vector<int64_t> readiness;
	// CollectiveGraph::link preserves the rank-ordered member positions of each materialized gate.
	for (int i = 0; i < gate.members_size(); ++i) {
		if (!window.scan_candidates())
			return {};
		const auto& member = gate.members(i);
		const auto position = result.graph[index].prerequisites[i];
		if (position >= result.events.size() || !member.has_earliest_ns() || !member.has_latest_ns() ||
		    member.earliest_ns() != member.latest_ns() ||
		    key(member.evidence()) != key(result.events[position]->id()) ||
		    (i && member.rank() <= gate.members(i - 1).rank()))
			return {};
		const auto& at = dependency_time(*result.events[position], true);
		if (!exact(at) || at.normalized_ns() != member.latest_ns())
			return {};
		readiness.push_back(member.latest_ns());
	}
	std::ranges::sort(readiness);
	const auto latest = readiness[threshold - 1];
	if ((threshold < readiness.size() && readiness[threshold] == latest) || latest != gate.maximum_ready_ns())
		return {};
	return latest;
}

bool overlapping_work(const v1::Event& seed, const v1::Event& other) {
	if (&seed == &other || !end(other) ||
	    !(other.has_execution() || other.has_activity() || other.storage_io().phase() == IO::DEVICE_SERVICE))
		return false;
	const auto a = time_range(other.stamp());
	const auto b = time_range(*end(other));
	return !a || !b || (a->earliest < end(seed)->normalized_ns() && b->latest > seed.stamp().normalized_ns());
}

bool verified_schedule(const Window& window, const v1::Event& event) {
	if (!event.has_replay_resource())
		return true;
	if (!verified_pool_member(event) || window.incomplete_index || window.incomplete_candidates)
		return false;
	const auto& spec = event.replay_resource();
	const auto members = window.events_for_resource(key(spec.pool()));
	if (members.empty() || members.size() > window.candidate_limit())
		return false;
	for (const auto* member : members) {
		if (!window.scan_candidates() || !verified_pool_member(*member) || !window.contains_interval(*member) ||
		    !window.lifecycle_allows(*member, spec.pool()) ||
		    window.gaps.contains(member->id().source_instance()) ||
		    member->replay_resource().capacity() != spec.capacity() ||
		    key(member->replay_resource().pool()) != key(spec.pool()))
			return false;
	}
	if (members.size() <= spec.capacity())
		return true;
	std::vector<SimTask> tasks;
	int64_t first = INT64_MAX;
	uint64_t released = UINT64_MAX;
	for (const auto* e : members) {
		const auto* finish = end(*e);
		if (!finish || !exact(e->stamp()) || !exact(*finish) || e->dependencies_size() ||
		    e->stamp().normalized_ns() >= finish->normalized_ns() ||
		    !(e->execution().predecessors_complete() || e->activity().predecessors_complete() ||
		      e->storage_io().phase() == IO::DEVICE_SERVICE))
			return false;
		const auto duration = elapsed(e->stamp(), *finish);
		if (!duration || *duration != distance(e->stamp().normalized_ns(), finish->normalized_ns()))
			return false;
		first = std::min(first, e->stamp().normalized_ns());
		released = std::min(released, e->replay_release_ns());
		auto& task = tasks.emplace_back();
		task.resource_pool = "pool";
		task.duration_ns = *duration;
		task.release_ns = e->replay_release_ns();
		task.priority = e->replay_resource().priority();
		task.source = e->id().source_instance();
		task.sequence = e->id().sequence();
	}
	const auto schedule = simulate_discrete_events(tasks, {{"pool", spec.capacity()}}, 0);
	if (!schedule.valid || window.interrupted())
		return false;
	for (size_t i = 0; i < members.size(); ++i)
		if (schedule.start_ns[i] < released ||
		    schedule.start_ns[i] - released != distance(first, members[i]->stamp().normalized_ns()))
			return false;
	return true;
}

bool independent_controls(const Window& window, const v1::Event& seed, const v1::Identity& origin,
                          const std::set<EventKey>& participants, uint64_t duration, uint64_t cap,
                          v1::ImpactTarget& target) {
	const auto& c = controls(seed);
	const bool automatic = !c.has_before() && !c.has_local() && !c.has_peer() && !c.has_healthy_device();
	uint64_t fastest = UINT64_MAX, slowest = 0;
	std::set<EventKey> refs;
	std::set<ResourceKey> devices;
	std::set<std::string_view> requests, remote;
	bool prior = false, local = false;
	auto missing = [&](const char* reason, const v1::Event* e) {
		if (e)
			*target.add_contradicting_refs() = e->id();
		target.add_missing_evidence(reason);
		return false;
	};
	auto include = [&](const v1::Event* e, const v1::EventId* ref) {
		if (!e || participants.contains(key(e->id())) || !refs.insert(key(e->id())).second ||
		    !equivalent(window, seed, *e) || !end(*e) || !exact(e->stamp()) || !exact(*end(*e)) ||
		    !window.contains_interval(*e) || e->has_replay_resource() || e->replay_release_ns() ||
		    e->dependencies_size() || e->workload_class() != seed.workload_class() ||
		    e->workload_cohort() != seed.workload_cohort() || e->provider() != seed.provider() ||
		    e->contract_revision() != seed.contract_revision())
			return missing("comparable_baseline", e);
		for (const auto& group : seed.resources())
			if (group.kind() == "collective_group" &&
			    (!stable(group) || !has_resource(*e, group) || !window.lifecycle_allows(*e, group)))
				return missing("comparable_baseline", e);
		const auto* device = resource_of(*e, origin.kind());
		if (!device || !window.lifecycle_allows(*e, *device) ||
		    (!automatic && !devices.insert(key(*device)).second) ||
		    (seed.has_storage_io() && !requests.insert(e->storage_io().request_id()).second))
			return missing("comparable_baseline", e);
		const bool same = key(*device) == key(origin);
		const bool on_host = e->host_id() == seed.host_id();
		if (same) {
			if ((!automatic && ref != &c.before()) || !on_host ||
			    end(*e)->normalized_ns() > seed.stamp().normalized_ns())
				return missing("comparable_baseline", e);
			prior = true;
		} else {
			if ((!automatic && (ref == &c.before() || (ref == &c.local()) != on_host)) ||
			    !overlapping_work(seed, *e) || (seed.has_actor() && key(seed.actor()) == key(e->actor())))
				return missing("shared_confounder", e);
			if (on_host)
				local = true;
			else
				remote.insert(e->host_id());
		}
		const auto length = elapsed(e->stamp(), *end(*e));
		if (!length || !*length || *length != distance(e->stamp().normalized_ns(), end(*e)->normalized_ns()))
			return missing("uncertain_clock_duration", e);
		if (*length >= duration)
			return missing("shared_confounder", e);
		fastest = std::min(fastest, *length);
		slowest = std::max(slowest, *length);
		return true;
	};
	if (automatic) {
		// Use the entire eligible cohort. Selecting the fastest samples biases both bounds.
		for (const auto& [id, e] : window.events) {
			if (!window.scan_candidates())
				return missing("incomplete_impact_graph", nullptr);
			if (&seed == e || !controls(*e).independent() ||
			    controls(*e).context_digest() != c.context_digest() ||
			    e->workload_class() != seed.workload_class() ||
			    e->workload_cohort() != seed.workload_cohort())
				continue;
			const auto* device = resource_of(*e, origin.kind());
			if (!device || !end(*e) ||
			    (key(*device) == key(origin) ? end(*e)->normalized_ns() > seed.stamp().normalized_ns()
			                                 : !overlapping_work(seed, *e)))
				continue;
			if (refs.size() >= 64)
				return missing("control_cohort_budget", nullptr);
			if (!include(e, nullptr))
				return false;
		}
	} else {
		for (const auto* ref : {&c.before(), &c.local(), &c.peer(), &c.healthy_device()})
			if (!window.scan_candidates() || !include(window.find_event(key(*ref)), ref))
				return false;
	}
	if (!prior || !local || remote.size() < 2 || !cap)
		return missing("comparable_baseline", nullptr);
	for (const auto& ref : refs)
		*target.add_control_refs() = window.find_event(ref)->id();
	target.mutable_delay_ns()->set_lower_ns(std::min(cap, duration - slowest));
	target.mutable_delay_ns()->set_upper_ns(std::min(cap, duration - fastest));
	return true;
}
}  // namespace
void assess_delay(const Solved& result, const Window& window, const std::vector<size_t>& path,
                  v1::ImpactTarget& target) {
	const auto& seed = *result.events[path.back()];
	const auto& io = seed.storage_io();
	const auto& c = controls(seed);
	auto missing = [&](const char* reason) { target.add_missing_evidence(reason); };
	if (c.context_digest().empty())
		return missing("comparable_baseline");
	if (!c.independent() || !is_lower_hex(c.context_digest(), 64))
		return missing("shared_confounder");
	if (!end(seed) || !exact(seed.stamp()) || !exact(*end(seed)) || !verified_schedule(window, seed) ||
	    (seed.replay_release_ns() && !seed.has_replay_resource()) ||
	    (seed.has_storage_io() &&
	     (io.outcome() != v1::SATISFIED || io.operation().empty() || io.phase() != IO::DEVICE_SERVICE ||
	      (io.attempt() != 1 && !retry(window, seed)))))
		return missing("unverified_delay_path");
	const auto duration = elapsed(seed.stamp(), *end(seed));
	if (!duration || !*duration || *duration != distance(seed.stamp().normalized_ns(), end(seed)->normalized_ns()))
		return missing("uncertain_clock_duration");
	auto cap = *duration;
	std::set<EventKey> participants;
	participants.insert(key(seed.id()));
	for (size_t j = 1; j < path.size(); ++j) {
		const auto child_index = path[j - 1];
		const auto before = completion(result, window, path[j]);
		if (!before)
			return missing("unverified_delay_path");
		const auto& parents = result.graph[child_index].prerequisites;
		if (child_index < result.events.size()) {
			const auto& child = *result.events[child_index];
			participants.insert(key(child.id()));
			const auto& at = dependency_time(child, false);
			if (!exact(at) || *before > at.normalized_ns() || !verified_schedule(window, child))
				return missing("unverified_delay_path");
			const auto& s = child.storage_io();
			if (s.phase() == IO::CONSUME || child.has_wait()) {
				const auto& begin = child.has_wait() ? child.stamp() : s.join_begin();
				if (!exact(begin) || begin.normalized_ns() >= *before ||
				    (!child.has_wait() && !s.joined()))
					return missing("checkpoint_not_blocking");
				cap = std::min(cap, distance(begin.normalized_ns(), *before));
			}
			if (!child.has_storage_io() && !child.has_wait() && at.normalized_ns() != *before)
				return missing("unmodeled_slack");
			if (child.replay_release_ns() && !child.has_replay_resource())
				return missing("unverified_release");
			if ((s.phase() == IO::COMMIT || s.phase() == IO::EC_DECODE) &&
			    (s.required() != parents.size() ||
			     (s.acknowledgement() != v1::ALL && !verified_winners(window, child, target))))
				return missing("unverified_alternatives");
			if (child.has_wait() && child.wait().mode() != v1::ALL &&
			    !verified_wait(result, window, child_index, target))
				return missing("unverified_alternatives");
			for (auto& ref : child.wait().replay_gate().candidates())
				participants.insert(key(ref));
			for (auto& ref : s.replay_gate().candidates())
				participants.insert(key(ref));
		} else {
			const auto ready = completion(result, window, child_index);
			if (!ready)
				return missing("unverified_aggregate");
			if (*ready != *before)
				return missing("noncritical_branch");
		}
		for (auto other : parents) {
			if (!window.scan_candidates())
				return;
			if (other == path[j])
				continue;
			const auto t = completion(result, window, other);
			if (!t)
				return missing("unverified_alternatives");
			if (other < result.events.size())
				participants.insert(key(result.events[other]->id()));
			if (child_index >= result.events.size() && *t > *before)
				continue;
			if (*t >= *before) {
				if (other < result.events.size())
					*target.add_contradicting_refs() = result.events[other]->id();
				return missing("noncritical_branch");
			}
			cap = std::min(cap, distance(*t, *before));
		}
	}
	const auto& r = result.diagnosis.impact_summary().filter().resource();
	const auto* origin = resource_of(seed, r.kind());
	if (!origin)
		return missing("unverified_resource");
	for (auto* other : window.events_for_resource(key(*origin))) {
		if (!window.scan_candidates())
			return;
		if (!participants.contains(key(other->id())) && overlapping_work(seed, *other)) {
			if (seed.has_replay_resource() && other->has_replay_resource() &&
			    key(seed.replay_resource().pool()) == key(other->replay_resource().pool()) &&
			    controls(*other).independent() && is_lower_hex(controls(*other).context_digest(), 64) &&
			    seed.has_actor() && other->has_actor() && stable(seed.actor()) && stable(other->actor()) &&
			    key(seed.actor()) != key(other->actor()) && verified_pool_member(*other))
				continue;
			*target.add_contradicting_refs() = other->id();
			return missing("shared_confounder");
		}
	}
	if (!independent_controls(window, seed, *origin, participants, *duration, cap, target))
		return;
	target.set_strongest_claim("L2");
	missing("independent_validation");
}
}  // namespace etrace::causality::detail
