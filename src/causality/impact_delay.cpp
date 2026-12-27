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
}  // namespace

void assess_delay(const Solved& result, const Window& window, const std::vector<size_t>& path,
                  v1::ImpactTarget& target) {
	const auto& seed = *result.events[path.back()];
	const auto& io = seed.storage_io();
	const auto& c = io.controls();
	auto missing = [&](const char* reason) { target.add_missing_evidence(reason); };
	if (!io.has_controls() || !c.has_before() || !c.has_local() || !c.has_peer() || !c.has_healthy_device())
		return missing("comparable_baseline");
	if (!c.independent() || !is_lower_hex(c.context_digest(), 64))
		return missing("shared_confounder");
	if (path.size() != 4 || path[1] >= result.events.size() || path[2] >= result.events.size() ||
	    result.events[path[0]]->storage_io().phase() != IO::CONSUME ||
	    !result.events[path[0]]->storage_io().joined() || io.phase() != IO::DEVICE_SERVICE ||
	    io.has_retry_after() || io.attempt() != 1 || io.operation().empty() || !exact(seed.stamp()) ||
	    !exact(io.end()) || result.graph[path[0]].prerequisites.size() != 1)
		return missing("unverified_delay_path");
	const auto& consume = result.events[path[0]]->storage_io();
	const auto& joined = consume.join_begin();
	const auto& committed = result.events[path[1]]->stamp();
	if (!consume.has_join_begin() || !exact(joined) || !exact(committed) ||
	    joined.normalized_ns() >= committed.normalized_ns())
		return missing("checkpoint_not_blocking");
	const auto& commit = result.events[path[1]]->storage_io();
	const auto& ack = *result.events[path[2]];
	if (commit.acknowledgement() != v1::ALL || !exact(ack.stamp()) ||
	    commit.required() != result.graph[path[1]].prerequisites.size())
		return missing("unverified_alternatives");
	uint64_t cap = std::min(distance(joined.normalized_ns(), committed.normalized_ns()),
	                        distance(seed.stamp().normalized_ns(), io.end().normalized_ns()));
	for (auto other : result.graph[path[1]].prerequisites) {
		if (other == path[2])
			continue;
		if (other >= result.events.size() || !exact(result.events[other]->stamp()) ||
		    result.events[other]->storage_io().phase() != IO::REPLICA_ACK)
			return missing("unverified_alternatives");
		auto competing = result.events[other]->stamp().normalized_ns();
		if (competing >= ack.stamp().normalized_ns())
			return missing("noncritical_branch");
		cap = std::min(cap, distance(competing, ack.stamp().normalized_ns()));
	}
	const auto duration = elapsed(seed.stamp(), io.end());
	if (!duration || !*duration || *duration != distance(seed.stamp().normalized_ns(), io.end().normalized_ns()))
		return missing("uncertain_clock_duration");
	uint64_t fastest = UINT64_MAX, slowest = 0;
	std::set<std::string_view> requests;
	std::set<ResourceKey> devices;
	for (const auto* ref : {&c.before(), &c.local(), &c.peer(), &c.healthy_device()}) {
		const auto* control = window.find_event(key(*ref));
		if (!control || !comparable_control(window, seed, *control) ||
		    !requests.insert(control->storage_io().request_id()).second ||
		    !devices.insert(key(control->storage_io().device())).second)
			return missing("comparable_baseline");
		const auto& b = control->storage_io();
		if (ref == &c.before()) {
			if (key(b.device()) != key(io.device()) ||
			    b.end().normalized_ns() > seed.stamp().normalized_ns())
				return missing("comparable_baseline");
		} else if ((ref == &c.local()) != (control->host_id() == seed.host_id()) ||
		           control->stamp().normalized_ns() >= io.end().normalized_ns() ||
		           b.end().normalized_ns() <= seed.stamp().normalized_ns())
			return missing("shared_confounder");
		const auto length = elapsed(control->stamp(), b.end());
		if (!length || !*length ||
		    *length != distance(control->stamp().normalized_ns(), b.end().normalized_ns()))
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
