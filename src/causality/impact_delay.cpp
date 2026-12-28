#include "causality/impact_delay.h"
#include "analysis/storage_io.h"
#include "platform/hex.h"

namespace etrace::causality::detail {
namespace {
using IO = v1::StorageIO;
bool exact(const v1::ClockStamp& s) {
	auto t = time_range(s);
	return t && t->earliest == t->latest;
}

bool verified_winners(const Window& window, const v1::Event& event) {
	const auto& io = event.storage_io();
	const auto& gate = io.replay_gate();
	if (!gate.complete() || !gate.equivalent() || !gate.no_cancellation() ||
	    gate.candidates_size() < io.accepted_size() || window.incomplete_candidates)
		return false;
	std::set<EventKey> winners;
	for (const auto& id : io.accepted())
		winners.insert(key(id));
	std::set<ResourceKey> targets;
	std::set<std::string_view> fragments;
	int64_t latest = INT64_MIN, earliest = INT64_MAX;
	std::set<std::string> reasons;
	for (const auto& id : gate.candidates()) {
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
		else
			earliest = std::min(earliest, ack->stamp().normalized_ns());
	}
	return reasons.empty() && winners.empty() && latest <= earliest;
}

bool comparable_control(const Window& window, const v1::Event& seed, const v1::Event& e) {
	const auto& a = seed.storage_io();
	const auto& b = e.storage_io();
	if (b.phase() != IO::DEVICE_SERVICE || !exact(e.stamp()) || !exact(b.end()) || b.outcome() != v1::SATISFIED ||
	    !b.actual_hit() || b.has_retry_after() || b.attempt() != 1 || a.request_id() == b.request_id() ||
	    a.operation() != b.operation() || a.length() != b.length() || a.cluster() != b.cluster() ||
	    a.require_topology() != b.require_topology() || a.placement_version() != b.placement_version() ||
	    a.snapshot_ref() != b.snapshot_ref() || a.controls().context_digest() != b.controls().context_digest() ||
	    b.device().kind() != a.device().kind())
		return false;
	std::set<std::string> reasons;
	storage_dependencies(window, e, reasons);
	return reasons.empty();
}
const v1::Identity* resource_of(const v1::Event& e, std::string_view kind) {
	if (e.has_storage_io())
		return &e.storage_io().device();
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

}  // namespace
void assess_delay(const Solved& result, const Window& window, const std::vector<size_t>& path,
                  v1::ImpactTarget& target) {
	const auto& seed = *result.events[path.back()];
	const auto& io = seed.storage_io();
	const auto& c = seed.has_storage_io() ? io.controls() : seed.delay_controls();
	auto missing = [&](const char* reason) { target.add_missing_evidence(reason); };
	if (!c.has_before() || !c.has_local() || !c.has_peer() || !c.has_healthy_device())
		return missing("comparable_baseline");
	if (!c.independent() || !is_lower_hex(c.context_digest(), 64))
		return missing("shared_confounder");
	if (!end(seed) || !exact(seed.stamp()) || !exact(*end(seed)) ||
	    (seed.has_storage_io() &&
	     (io.has_retry_after() || io.attempt() != 1 || io.operation().empty() || io.phase() != IO::DEVICE_SERVICE)))
		return missing("unverified_delay_path");
	const auto duration = elapsed(seed.stamp(), *end(seed));
	if (!duration || !*duration || *duration != distance(seed.stamp().normalized_ns(), end(seed)->normalized_ns()))
		return missing("uncertain_clock_duration");
	auto cap = *duration;
	for (size_t j = 1; j < path.size(); ++j) {
		if (path[j] >= result.events.size() || path[j - 1] >= result.events.size())
			return missing("unverified_aggregate");
		const auto& child = *result.events[path[j - 1]];
		const auto& before = dependency_time(*result.events[path[j]], true);
		const auto& start_at = dependency_time(child, false);
		if (!exact(before) || !exact(start_at) || before.normalized_ns() > start_at.normalized_ns() ||
		    child.has_replay_resource())
			return missing("unverified_delay_path");
		const auto& s = child.storage_io();
		if (s.phase() == IO::CONSUME || child.has_wait()) {
			const auto& begin = child.has_wait() ? child.stamp() : s.join_begin();
			if (!exact(begin) || begin.normalized_ns() >= before.normalized_ns() ||
			    (!child.has_wait() && !s.joined()))
				return missing("checkpoint_not_blocking");
			cap = std::min(cap, distance(begin.normalized_ns(), before.normalized_ns()));
		}
		if (!child.has_storage_io() && !child.has_wait() && start_at.normalized_ns() != before.normalized_ns())
			return missing("unmodeled_slack");
		if (child.replay_release_ns())
			return missing("unverified_release");
		const auto& parents = result.graph[path[j - 1]].prerequisites;
		if ((s.phase() == IO::COMMIT || s.phase() == IO::EC_DECODE) && s.required() != parents.size())
			return missing("unverified_alternatives");
		if ((s.phase() == IO::COMMIT || s.phase() == IO::EC_DECODE) && s.acknowledgement() != v1::ALL &&
		    !verified_winners(window, child))
			return missing("unverified_alternatives");
		if (child.has_wait() && child.wait().mode() != v1::ALL)
			return missing("unverified_alternatives");
		for (auto other : parents) {
			if (other == path[j])
				continue;
			if (other >= result.events.size())
				return missing("unverified_alternatives");
			const auto& t = dependency_time(*result.events[other], true);
			if (!exact(t))
				return missing("unverified_alternatives");
			if (t.normalized_ns() >= before.normalized_ns()) {
				*target.add_contradicting_refs() = result.events[other]->id();
				return missing("noncritical_branch");
			}
			cap = std::min(cap, distance(t.normalized_ns(), before.normalized_ns()));
		}
	}
	const auto& r = result.diagnosis.impact_summary().filter().resource();
	const auto* origin = resource_of(seed, r.kind());
	if (!origin)
		return missing("unverified_resource");
	uint64_t fastest = UINT64_MAX, slowest = 0;
	std::set<EventKey> refs;
	std::set<ResourceKey> devices;
	std::set<std::string_view> requests;
	for (const auto* ref : {&c.before(), &c.local(), &c.peer(), &c.healthy_device()}) {
		const auto* e = window.find_event(key(*ref));
		if (!e || !refs.insert(key(*ref)).second || !equivalent(window, seed, *e) || !end(*e) ||
		    !exact(e->stamp()) || !exact(*end(*e)))
			return missing("comparable_baseline");
		const auto* device = resource_of(*e, r.kind());
		if (!device || !devices.insert(key(*device)).second || !window.lifecycle_allows(*e, *device) ||
		    (seed.has_storage_io() && !requests.insert(e->storage_io().request_id()).second))
			return missing("comparable_baseline");
		if (ref == &c.before()) {
			if (key(*device) != key(*origin) || end(*e)->normalized_ns() > seed.stamp().normalized_ns())
				return missing("comparable_baseline");
		} else if ((ref == &c.local()) != (e->host_id() == seed.host_id()) ||
		           e->stamp().normalized_ns() >= end(seed)->normalized_ns() ||
		           end(*e)->normalized_ns() <= seed.stamp().normalized_ns())
			return missing("shared_confounder");
		const auto length = elapsed(e->stamp(), *end(*e));
		if (!length || !*length || *length != distance(e->stamp().normalized_ns(), end(*e)->normalized_ns()))
			return missing("uncertain_clock_duration");
		fastest = std::min(fastest, *length);
		slowest = std::max(slowest, *length);
	}
	if (!cap || slowest >= *duration)
		return missing("shared_confounder");
	for (const auto* ref : {&c.before(), &c.local(), &c.peer(), &c.healthy_device()})
		*target.add_control_refs() = *ref;
	target.mutable_delay_ns()->set_lower_ns(std::min(cap, *duration - slowest));
	target.mutable_delay_ns()->set_upper_ns(std::min(cap, *duration - fastest));
	target.set_strongest_claim("L2");
	missing("independent_validation");
}
}  // namespace etrace::causality::detail
