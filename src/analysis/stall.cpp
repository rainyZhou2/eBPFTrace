#include "analysis/stall.h"

#include "analysis/device_coverage.h"
#include "analysis/nccl_evidence.h"
#include "causality/window.h"

#include <algorithm>
#include <map>
#include <optional>
#include <ranges>
#include <set>
#include <string_view>
#include <utility>
#include <vector>

namespace etrace::causality {
namespace {

using Interval = std::pair<int64_t, int64_t>;
using Intervals = std::vector<Interval>;

std::optional<Interval> measured_interval(const v1::Event& event, const v1::WindowInput& input) {
	const auto* finish = end(event);
	if (!finish || !elapsed(start(event), *finish)) {
		return {};
	}
	auto a = time_range(start(event));
	auto b = time_range(*finish);
	if (!a || !b || a->earliest != a->latest || b->earliest != b->latest || a->earliest > b->latest ||
	    a->earliest < input.begin_ns() || b->latest > input.end_ns()) {
		return {};
	}
	return Interval{a->earliest, b->latest};
}

template <class Key>
std::optional<uint64_t> total(std::map<Key, Intervals>& groups) {
	uint64_t sum = 0;
	for (auto& [_, intervals] : groups) {
		merge_slices(intervals);
		for (auto [begin, end] : intervals) {
			if (!add_duration(sum, distance(begin, end), sum)) {
				return {};
			}
		}
	}
	return groups.empty() ? std::nullopt : std::optional(sum);
}

using Events = std::map<EventKey, const v1::Event*>;

void cpu_wait(v1::Diagnosis& out, const v1::WindowInput& input, const std::map<EventKey, const v1::Event*>& events) {
	using Thread = std::pair<std::string_view, ResourceKey>;
	std::map<Thread, Intervals> threads;
	std::map<Thread, std::pair<std::string_view, uint64_t>> clocks;
	for (const auto& edge : out.edges()) {
		if (edge.grade() != v1::SEMANTIC || edge.relation() != v1::SCHED_WAKE) {
			continue;
		}
		const auto& event = *events.at(key(edge.dependent()));
		const auto& from = start(event);
		const auto& to = *end(event);
		const auto begin = time_range(from);
		const auto finish = time_range(to);
		if (!begin || !finish || begin->earliest < input.begin_ns() || finish->latest > input.end_ns() ||
		    begin->earliest > finish->latest || !elapsed(from, to) ||
		    to.raw_ns() > static_cast<uint64_t>(INT64_MAX)) {
			return;
		}
		const Thread thread{event.host_id(), key(event.actor())};
		const std::pair<std::string_view, uint64_t> clock{from.domain(), from.calibration_epoch()};
		if (clocks.emplace(thread, clock).first->second != clock) {
			return;
		}
		// Host clock offset uncertainty cancels for intervals in one monotonic epoch.
		if (from.domain() == "monotonic") {
			threads[thread].emplace_back(static_cast<int64_t>(from.raw_ns()),
			                             static_cast<int64_t>(to.raw_ns()));
		} else if (auto interval = measured_interval(event, input)) {
			threads[thread].push_back(*interval);
		} else {
			return;
		}
	}
	if (auto blocked = total(threads)) {
		out.set_thread_blocked_ns(*blocked);
	}
}

uint64_t positive(int64_t from, int64_t to) {
	return from < to ? distance(from, to) : 0;
}

v1::Claim& claim(v1::Diagnosis& out, const v1::Event& target, const char* kind, const char* level) {
	auto& c = *out.add_claims();
	c.set_claim_id("claim-" + std::to_string(out.claims_size()));
	c.set_kind(kind);
	c.set_level(level);
	c.set_state("UNKNOWN");
	c.set_unit("ns");
	c.add_rule_versions("stall-v2");
	*c.mutable_target() = target.id();
	*c.add_evidence_refs() = target.id();
	if (target.collective().has_device())
		*c.mutable_scope() = target.collective().device();
	return c;
}

void measure(v1::Claim& c, uint64_t lower, std::optional<uint64_t> upper = {}) {
	c.set_state("VERIFIED");
	c.mutable_bounds()->set_lower_ns(lower);
	if (upper)
		c.mutable_bounds()->set_upper_ns(*upper);
}

struct Latest {
	const v1::Event* source = nullptr;
	int64_t first = INT64_MIN;
	int64_t second = INT64_MIN;
	void add(const v1::Event* event, int64_t t) {
		if (!source || t > first) {
			second = first;
			first = t;
			source = event;
		} else {
			second = std::max(second, t);
		}
	}
	int64_t excluding(const v1::Event* e) const { return source == e ? second : first; }
};

struct Gate {
	Events by_id;
	std::map<EventKey, NcclBinding> kernels;
	const v1::ClockStamp& arrival(const v1::Event& ready) const {
		auto binding = kernels.find(key(ready.id()));
		return binding == kernels.end() ? ready.stamp() : binding->second.kernel->stamp();
	}
	std::map<uint32_t, const v1::Event*> ready;
	Latest lo, hi;
	bool bounded = true;
};

struct Blockers {
	std::vector<const v1::Event*> observations;
	bool conflicting_proof = false;
};

std::map<EventKey, Blockers> index_blockers(const Events& events) {
	std::map<EventKey, Blockers> result;
	std::map<std::pair<std::string_view, std::string_view>, const v1::Event*> pins;
	for (const auto& [id, event] : events) {
		if (!event->has_device_stall())
			continue;
		auto& group = result[key(event->device_stall().blocked_phase())];
		group.observations.push_back(event);
		if (event->provider() != "etrace-device-coverage" || event->capture_ref().empty())
			continue;
		const auto [it, inserted] = pins.try_emplace({id.first, event->capture_ref()}, event);
		if (inserted)
			continue;
		// A native witness pins one observation and its exact kernel/phase bindings, not a reusable token.
		const auto& first = *it->second;
		if (first.stamp().SerializeAsString() != event->stamp().SerializeAsString() ||
		    first.device_stall().SerializeAsString() != event->device_stall().SerializeAsString()) {
			group.conflicting_proof = true;
			result.at(key(first.device_stall().blocked_phase())).conflicting_proof = true;
		}
	}
	return result;
}

bool intersects(const Intervals& work, Interval interval) {
	const auto start = std::ranges::upper_bound(work, interval.first, {}, &Interval::second);
	return start != work.end() && start->first < interval.second;
}

using Assessment = v1::CoverageAssessment;

void record_interval(Assessment& assessment, Assessment::Kind kind, Interval span) {
	constexpr int kMaxIntervals = 256;
	if (span.first >= span.second)
		return;
	if (assessment.intervals_size() >= kMaxIntervals) {
		assessment.set_intervals_truncated(true);
		return;
	}
	auto* bounds = assessment.add_intervals();
	bounds->set_kind(kind);
	bounds->set_begin_ns(span.first);
	bounds->set_end_ns(span.second);
}

struct Exposure {
	Intervals lower, upper;
};

bool declares_progress(const v1::Event& event) {
	const auto& c = event.collective();
	return c.has_progress_service() || !c.progress_services().empty() ||
	       std::ranges::any_of(event.resources(),
	                           [](const auto& r) { return r.kind() == "communication_progress"; });
}

bool subtract(const Intervals& waits, const Intervals& work, Intervals& result, size_t& scans, Assessment* audit) {
	for (auto [cursor, stop] : waits) {
		if (audit)
			record_interval(*audit, Assessment::BLOCKED, {cursor, stop});
		auto it = std::ranges::upper_bound(work, cursor, {}, &Interval::second);
		for (; it != work.end() && it->first < stop; ++it) {
			if (!scans)
				return false;
			--scans;
			if (audit)
				record_interval(*audit, Assessment::MASKED,
				                {std::max(cursor, it->first), std::min(stop, it->second)});
			if (cursor < it->first)
				result.emplace_back(cursor, it->first);
			cursor = std::max(cursor, it->second);
		}
		if (cursor < stop)
			result.emplace_back(cursor, stop);
	}
	return true;
}

std::optional<uint64_t> overlap(const Intervals& work, Interval range, size_t& scans) {
	uint64_t ns = 0;
	if (range.first >= range.second)
		return ns;
	auto it = std::ranges::upper_bound(work, range.first, {}, &Interval::second);
	for (; it != work.end() && it->first < range.second; ++it) {
		if (!scans)
			return {};
		--scans;
		ns += distance(std::max(range.first, it->first), std::min(range.second, it->second));
	}
	return ns;
}

std::optional<Exposure> exposed(const DeviceCoverage& coverage, const Gate& gate, const v1::Event& done,
                                const Blockers& blocked, Interval inner, Interval outer,
                                const std::set<EventKey>& verified_progress, v1::CoverageAssessment& assessment,
                                std::set<EventKey>& evidence, size_t& scans) {
	auto fail = [&](const char* reason, const char* state = "PARTIAL") -> std::optional<Exposure> {
		assessment.set_state(state);
		assessment.add_reason_codes(reason);
		return {};
	};
	const auto requested = outer;
	for (const auto& [source, stream] : coverage.streams) {
		if (stream.registration->owner_begin_ns)
			continue;
		outer.first = std::max(outer.first, time_range(stream.open->stamp())->latest);
		outer.second =
		        std::min(outer.second, time_range(stream.close->coverage_manifest().watermark())->earliest);
	}
	if (outer.first >= outer.second)
		return fail("incomplete_device_window");
	inner.first = std::max(inner.first, outer.first);
	inner.second = std::min(inner.second, outer.second);
	if (outer != requested) {
		assessment.add_reason_codes("incomplete_device_window");
		record_interval(assessment, Assessment::UNVERIFIED, {requested.first, outer.first});
		record_interval(assessment, Assessment::UNVERIFIED, {outer.second, requested.second});
	}
	if (coverage.proof.size() > scans)
		return fail("activity_budget_exhausted");
	scans -= coverage.proof.size();
	for (auto* marker : coverage.proof) {
		evidence.insert(key(marker->id()));
		*assessment.add_evidence_refs() = marker->id();
	}
	const bool native = done.provider() == "etrace-nccl";
	if (native && blocked.conflicting_proof)
		return fail("nccl_protocol_conflict", "CONFLICT");
	bool native_wait = false;
	std::set<EventKey> additional;
	Intervals waits, possible;
	for (auto* event : blocked.observations) {
		const auto& s = event->device_stall();
		if (s.evidence_version() != 1 || s.interval_kind() != v1::DeviceStall::PROTOCOL_BLOCKED)
			continue;
		if (s.coverage_refs_size() != 2)
			return fail("invalid_blocker_binding", "CONFLICT");
		const auto stream = std::ranges::find_if(coverage.streams, [&](const auto& entry) {
			return entry.second.registration->attestor == event->id().source_instance();
		});
		if (stream == coverage.streams.end())
			return fail("invalid_blocker_binding", "CONFLICT");
		if (!stream->second.verified)
			continue;
		const auto& open = *stream->second.open;
		const auto& close = *stream->second.close;
		if (s.device().kind() == "gpu_partition" &&
		    (s.physical_device().opaque_id() != stream->second.registration->physical_device ||
		     s.physical_device().generation() != stream->second.registration->physical_generation))
			return fail("physical_device_conflict", "CONFLICT");
		if (!valid_device_evidence(*event) || key(s.device()) != key(done.collective().device()) ||
		    event->id().source_instance() != stream->second.registration->attestor ||
		    (!stream->second.segmented &&
		     (key(s.coverage_refs(0)) != key(open.id()) || key(s.coverage_refs(1)) != key(close.id()))))
			return fail("invalid_blocker_binding", "CONFLICT");
		const auto from = time_range(event->stamp());
		const auto to = time_range(s.end());
		if (!from || !to || from->earliest > to->latest)
			return fail("blocker_clock_conflict", "CONFLICT");
		if (stream->second.segmented) {
			auto interval = stream->second.sealed.find({key(s.coverage_refs(0)), key(s.coverage_refs(1))});
			if (interval == stream->second.sealed.end())
				continue;
			if (from->earliest < interval->second.first || to->latest > interval->second.second)
				return fail("blocker_frame_conflict", "CONFLICT");
		}
		const auto& registration = *stream->second.registration;
		if (registration.owner_begin_ns &&
		    (from->earliest < static_cast<int64_t>(registration.owner_begin_ns) ||
		     to->latest > static_cast<int64_t>(registration.owner_end_ns)))
			return fail("blocker_owner_conflict", "CONFLICT");
		const auto peer_id = key(s.upstream_phase());
		const auto match = gate.ready.find(done.collective().rank());
		if (match == gate.ready.end() || key(match->second->id()) == peer_id)
			return fail("invalid_peer", "CONFLICT");
		auto upstream = gate.by_id.find(peer_id);
		if (upstream == gate.by_id.end())
			return fail("invalid_peer", "CONFLICT");
		const auto& device = upstream->second->collective().device();
		if (!stable(device) || device.scope() != upstream->second->host_id() || key(device) == key(s.device()))
			return fail("unverified_peer_device");
		if (native) {
			const auto local = gate.kernels.find(key(match->second->id()));
			const auto peer = gate.kernels.find(peer_id);
			if (local == gate.kernels.end() || peer == gate.kernels.end())
				return fail("missing_nccl_kernel_binding");
			if (!matches_nccl_wait(*event, done, local->second, peer->second, *from, *to))
				return fail("nccl_protocol_conflict", "CONFLICT");
			native_wait = true;
			const auto& proof = peer->second.coverage->proof;
			if (proof.size() + 5 > scans)
				return fail("activity_budget_exhausted");
			scans -= proof.size() + 5;
			auto retain = [&](const auto& ref) {
				if (additional.insert(key(ref)).second) {
					evidence.insert(key(ref));
					*assessment.add_evidence_refs() = ref;
				}
			};
			for (const auto& ref : s.blocker_refs())
				retain(ref);
			for (const auto* marker : proof)
				retain(marker->id());
		} else if (s.blocker_refs_size() && (s.blocker_refs_size() != 2 || key(s.blocker_refs(0)) != peer_id ||
		                                     key(s.blocker_refs(1)) != key(done.id()))) {
			return fail("invalid_blocker_binding", "CONFLICT");
		}
		const auto peer_ready = time_range(gate.arrival(*upstream->second));
		const auto begin = std::max(inner.first, from->latest);
		const auto finish = std::min({inner.second, to->earliest, peer_ready->earliest});
		const auto lo = std::max(outer.first, from->earliest);
		const auto hi = std::min({outer.second, to->latest, peer_ready->latest});
		if (lo >= hi) {
			if (outer != requested && (to->latest <= outer.first || from->earliest >= outer.second))
				continue;
			return fail("unproven_blocker_interval");
		}
		possible.emplace_back(lo, hi);
		if (begin < finish)
			waits.emplace_back(begin, finish);
		*assessment.add_evidence_refs() = event->id();
		evidence.insert(key(event->id()));
	}
	merge_slices(waits);
	merge_slices(possible);
	// The native candidate lies inside its bound kernel. Other kernels remain opaque even during a verified wait.
	const auto& uncertain = native_wait ? coverage.concurrent_nccl : coverage.opaque;
	Intervals holes;
	if (native_wait && !subtract({outer}, waits, holes, scans, nullptr))
		return fail("activity_budget_exhausted");
	const bool opaque = !holes.empty() || intersects(uncertain, outer);
	const bool missing = intersects(coverage.unknown, outer);
	const bool expired = intersects(coverage.expired, outer);
	// A declared but unverified service can hide a wait even when CUPTI sealed the other activity classes.
	const bool unverified_progress = !verified_progress.contains(key(done.id())) && declares_progress(done);
	if (outer == requested && !missing && !expired)
		for (auto name : coverage.classes)
			if ((!opaque && !unverified_progress) || name != "communication")
				assessment.add_verified_classes(std::string(name));
	if (coverage.classes.size() != 3)
		return fail("incomplete_activity_classes");
	auto include = [&](const Intervals& slices) {
		auto it = std::ranges::upper_bound(slices, outer.first, {}, &Interval::second);
		for (; it != slices.end() && it->first < outer.second; ++it) {
			if (!scans)
				return false;
			--scans;
			holes.emplace_back(std::max(outer.first, it->first), std::min(outer.second, it->second));
		}
		return true;
	};
	if (opaque && !unverified_progress)
		assessment.add_reason_codes("communication_progress_unknown");
	if (missing)
		assessment.add_reason_codes(coverage.partial_issue.empty() ? "incomplete_device_window"
		                                                           : std::string(coverage.partial_issue));
	if (expired)
		assessment.add_reason_codes("heartbeat_expired");
	if (unverified_progress)
		return fail("communication_progress_unknown");
	if (!include(uncertain) || !include(coverage.unknown) || !include(coverage.expired))
		return fail("activity_budget_exhausted");
	merge_slices(holes);
	auto cursor = outer.first;
	for (auto gap : holes) {
		record_interval(assessment, Assessment::COVERED, {cursor, gap.first});
		record_interval(assessment, Assessment::UNVERIFIED, gap);
		cursor = gap.second;
	}
	record_interval(assessment, Assessment::COVERED, {cursor, outer.second});
	if (possible.empty())
		return fail("missing_protocol_blocker");
	if (!holes.empty()) {
		Intervals known, potential;
		if (!subtract(waits, holes, known, scans, nullptr) ||
		    !subtract(possible, holes, potential, scans, nullptr))
			return fail("activity_budget_exhausted");
		if (potential.empty()) {
			assessment.set_state("PARTIAL");
			return {};
		}
		waits.swap(known);
		possible.swap(potential);
	}
	Exposure result;
	if (!subtract(waits, coverage.work, result.lower, scans, &assessment) ||
	    !subtract(possible, coverage.inner_work, result.upper, scans, nullptr))
		return fail("activity_budget_exhausted");
	assessment.set_state(!holes.empty() || outer != requested ? "PARTIAL" : "VERIFIED");
	return result;
}

std::set<EventKey> progress_service(v1::Diagnosis& out, const Events& events,
                                    std::map<ResourceKey, DeviceCoverage>& devices) {
	std::set<EventKey> verified;
	std::map<EventKey, std::set<EventKey>> linked;
	std::map<EventKey, size_t> uses;
	for (const auto& edge : out.edges()) {
		if (edge.grade() != v1::SEMANTIC || edge.relation() != v1::EXECUTION_ORDER)
			continue;
		const auto& done = *events.at(key(edge.dependent()));
		if (!done.has_collective())
			continue;
		const auto& collective = done.collective();
		const auto id = key(edge.prerequisite());
		if ((key(collective.progress_service()) == id ||
		     std::ranges::any_of(collective.progress_services(),
		                         [&](const auto& ref) { return key(ref) == id; })) &&
		    linked[key(done.id())].insert(id).second)
			++uses[id];
	}
	auto duration = [](Intervals& spans) {
		merge_slices(spans);
		uint64_t ns = 0;
		for (auto [a, b] : spans)
			ns += distance(a, b);
		return ns;
	};
	for (const auto& [id, refs] : linked) {
		const auto& done = *events.at(id);
		const auto& c = done.collective();
		auto finish = time_range(done.stamp());
		if (!finish ||
		    refs.size() != static_cast<size_t>(c.has_progress_service() + c.progress_services_size()))
			continue;
		Intervals inner, outer;
		for (const auto& ref : refs) {
			const auto& work = *events.at(ref);
			auto start = time_range(work.stamp()), end = time_range(work.execution().end());
			if (!start || !end || end->earliest > finish->latest || start->earliest > end->latest ||
			    uses.at(ref) != 1)
				break;
			outer.emplace_back(start->earliest, end->latest);
			inner.emplace_back(start->latest, end->earliest);
		}
		if (outer.size() != refs.size())
			continue;
		auto& service = claim(out, done, "communication_service_ns", "L1");
		measure(service, duration(inner), duration(outer));
		for (const auto& ref : refs)
			*service.add_evidence_refs() = events.at(ref)->id();
		if (auto it = devices.find(key(c.device())); it != devices.end()) {
			auto& device = it->second;
			for (const auto& ref : refs)
				device.proof.push_back(events.at(ref));
			device.work.insert(device.work.end(), outer.begin(), outer.end());
			device.inner_work.insert(device.inner_work.end(), inner.begin(), inner.end());
			verified.insert(id);
		}
	}
	if (!linked.empty())
		for (auto& [_, device] : devices) {
			merge_slices(device.work);
			merge_slices(device.inner_work);
		}
	return verified;
}

void gpu_wait(v1::Diagnosis& out, const v1::WindowInput& input, const Window& window, std::set<EventKey>& evidence,
              const SolveBudget& budget) {
	const auto& events = window.events;
	auto coverage = verify_device_coverage(input, window, budget);
	std::map<std::string_view, Gate> indexed;
	for (const auto& node : out.aggregate_nodes()) {
		if (!node.complete() || node.predicate() != v1::ALL)
			continue;
		auto& gate = indexed[node.aggregate_id()];
		for (const auto& member : node.members()) {
			auto found = events.find(key(member.evidence()));
			if (found == events.end() || found->second->collective().phase() != v1::DEVICE_READY) {
				gate.bounded = false;
				break;
			}
			const auto* ready = found->second;
			gate.ready.emplace(member.rank(), ready);
			gate.by_id.emplace(found->first, ready);
			auto at = time_range(ready->stamp());
			if (window.gaps.contains(found->first.first) || !at || at->earliest < input.begin_ns() ||
			    at->latest >= input.end_ns()) {
				gate.bounded = false;
				break;
			}
			if (ready->provider() == "etrace-nccl") {
				auto device = coverage.find(key(ready->collective().device()));
				if (device != coverage.end()) {
					if (auto binding = bind_nccl(window, *ready, device->second)) {
						gate.kernels.emplace(found->first, *binding);
						at = time_range(binding->kernel->stamp());
					}
				}
			}
			gate.lo.add(ready, at->earliest);
			gate.hi.add(ready, at->latest);
		}
	}
	const auto verified_progress = progress_service(out, events, coverage);
	auto blockers = index_blockers(events);

	struct Totals {
		bool complete = true;
		std::map<ResourceKey, Intervals> lower, upper;
	};
	Totals physical, partitions;
	size_t scans = budget.max_edges;
	const bool consistent = !out.truncated();
	std::set<EventKey> visited;
	for (const auto& edge : out.aggregate_edges()) {
		if (budget.interrupted())
			return;
		if (!edge.prerequisite().has_aggregate_id() || !edge.dependent().has_event() ||
		    edge.grade() != v1::SEMANTIC)
			continue;
		const auto id = key(edge.dependent().event());
		const auto& done = *events.at(id);
		const auto& c = done.collective();
		if (c.phase() != v1::DEVICE_COMPLETE || c.outcome() != v1::SATISFIED)
			continue;
		auto& totals = c.device().kind() == "gpu_partition" ? partitions : physical;
		auto& complete = totals.complete;
		if (c.device().kind() != "gpu" && c.device().kind() != "gpu_partition")
			partitions.complete = physical.complete = false;
		auto found = indexed.find(edge.prerequisite().aggregate_id());
		if (found == indexed.end() || !found->second.bounded || window.gaps.contains(id.first) ||
		    !visited.insert(id).second) {
			complete = false;
			continue;
		}
		const auto& gate = found->second;
		const auto local = gate.ready.find(c.rank());
		auto finish = time_range(done.stamp());
		if (local == gate.ready.end() || gate.ready.size() < 2 || !finish || finish->latest >= input.end_ns() ||
		    finish->earliest < input.begin_ns() || local->second->host_id() != done.host_id()) {
			complete = false;
			continue;
		}
		const auto* ready = local->second;
		const auto start = *time_range(gate.arrival(*ready));
		const auto callback_finish = *finish;
		const auto binding = gate.kernels.find(key(ready->id()));
		if (binding != gate.kernels.end()) {
			const auto end = *time_range(binding->second.kernel->activity().end());
			if (end.earliest >= finish->earliest && end.latest <= finish->latest &&
			    same_process(done.execution_scope(), ready->execution_scope()))
				finish = end;
		}
		auto& assessment = *out.add_coverage_assessments();
		*assessment.mutable_target() = done.id();
		*assessment.mutable_scope() = c.device();
		const auto peer_lo = gate.lo.excluding(ready), peer_hi = gate.hi.excluding(ready);
		if (std::max(peer_lo, start.earliest) > finish->latest) {
			assessment.set_state("CONFLICT");
			assessment.add_reason_codes("clock_order_conflict");
			complete = false;
			continue;
		}
		auto& duration = claim(out, done, "collective_elapsed_ns", "L0");
		*duration.add_evidence_refs() = ready->id();
		const auto callback = *time_range(ready->stamp());
		measure(duration, positive(callback.latest, callback_finish.earliest),
		        positive(callback.earliest, callback_finish.latest));
		const Interval inner{start.latest, std::min(peer_lo, finish->earliest)};
		const Interval outer{start.earliest, std::min(peer_hi, finish->latest)};
		record_interval(assessment, Assessment::CANDIDATE, outer);
		auto& candidate = claim(out, done, "peer_arrival_delay_ns", "L1");
		candidate.set_aggregate_id(edge.prerequisite().aggregate_id());
		*candidate.add_evidence_refs() = ready->id();
		if (binding != gate.kernels.end())
			*candidate.add_evidence_refs() = binding->second.kernel->id();
		measure(candidate, positive(inner.first, inner.second), positive(outer.first, outer.second));
		auto& loss = claim(out, done, "exposed_wait_ns", "");
		loss.set_aggregate_id(edge.prerequisite().aggregate_id());
		auto device = coverage.find(key(c.device()));
		if (!stable(c.device()) || !stable(ready->collective().device()) ||
		    key(c.device()) != key(ready->collective().device()) || c.device().scope() != done.host_id()) {
			assessment.set_state("UNKNOWN");
			assessment.add_reason_codes("unverified_device_scope");
		} else if (device == coverage.end()) {
			assessment.set_state("UNKNOWN");
			assessment.add_reason_codes("missing_device_coverage");
		} else if (!device->second.issue.empty()) {
			assessment.set_state(device->second.conflict ? "CONFLICT" : "PARTIAL");
			assessment.add_reason_codes(std::string(device->second.issue));
		} else {
			const auto& d = device->second;
			auto proved = exposed(d, gate, done, blockers[id], inner, outer, verified_progress, assessment,
			                      evidence, scans);
			auto overlap_claim = [&](const char* name, const char* kind, const Intervals& inside,
			                         const Intervals& outside) {
				if (assessment.state() == "CONFLICT" ||
				    std::ranges::find(assessment.verified_classes(), name) ==
				            assessment.verified_classes().end())
					return;
				auto lo = overlap(inside, inner, scans);
				auto hi = overlap(outside, outer, scans);
				if (lo && hi && *lo <= *hi) {
					auto& work = claim(out, done, kind, "L1");
					work.set_aggregate_id(edge.prerequisite().aggregate_id());
					for (auto* e : d.proof)
						*work.add_evidence_refs() = e->id();
					measure(work, *lo, *hi);
				}
			};
			overlap_claim("compute", "overlapped_compute_ns", d.inner_compute, d.compute);
			overlap_claim("copy", "overlapped_copy_ns", d.inner_copy, d.copy);
			if (!proved) {
				record_interval(assessment, Assessment::UNVERIFIED, outer);
				*loss.mutable_reason_codes() = assessment.reason_codes();
				complete = false;
				continue;
			}
			uint64_t lower = 0, upper = 0;
			for (auto [a, b] : proved->lower) {
				lower += distance(a, b);
				record_interval(assessment, Assessment::EXPOSED, {a, b});
			}
			for (auto [a, b] : proved->upper) {
				upper += distance(a, b);
				record_interval(assessment, Assessment::POSSIBLE_EXPOSURE, {a, b});
			}
			if (lower > upper) {
				assessment.set_state("CONFLICT");
				assessment.add_reason_codes("exposure_bounds_conflict");
				*loss.mutable_reason_codes() = assessment.reason_codes();
				complete = false;
				continue;
			}
			if (assessment.state() != "VERIFIED") {
				complete = false;
				loss.set_level("L1");
				measure(loss, lower);
				loss.set_state("PARTIAL");
				*loss.mutable_reason_codes() = assessment.reason_codes();
				*loss.mutable_evidence_refs() = assessment.evidence_refs();
				continue;
			}
			auto& low = totals.lower[device->first];
			auto& high = totals.upper[device->first];
			low.insert(low.end(), proved->lower.begin(), proved->lower.end());
			high.insert(high.end(), proved->upper.begin(), proved->upper.end());
			loss.set_level("L1");
			measure(loss, lower, upper);
			for (auto& ref : assessment.evidence_refs())
				*loss.add_evidence_refs() = ref;
			continue;
		}
		record_interval(assessment, Assessment::UNVERIFIED, outer);
		*loss.mutable_reason_codes() = assessment.reason_codes();
		complete = false;
	}
	if (consistent && physical.complete) {
		if (auto sum = total(physical.lower))
			out.set_peer_gpu_impact_ns(*sum);
		if (auto sum = total(physical.upper))
			out.set_peer_gpu_impact_upper_ns(*sum);
	}
	if (consistent && partitions.complete) {
		if (auto sum = total(partitions.lower))
			out.set_peer_partition_impact_ns(*sum);
		if (auto sum = total(partitions.upper))
			out.set_peer_partition_impact_upper_ns(*sum);
	}
}

}  // namespace

void measure_stalls(v1::Diagnosis& diagnosis, const v1::WindowInput& input, const Window& window,
                    std::set<EventKey>& evidence, const SolveBudget& budget) {
	const auto& events = window.events;
	diagnosis.set_metric_semantics_version(2);
	cpu_wait(diagnosis, input, events);
	if (const auto target = events.find(key(input.target())); target != events.end()) {
		const auto& e = *target->second;
		if (e.observation().kind() == v1::ObservedInterval::GPU_HOST_WAIT && end(e)) {
			if (auto length = elapsed(e.stamp(), *end(e)))
				measure(claim(diagnosis, e, "host_wait_ns", "L0"), *length, *length);
		}
	}
	if (!diagnosis.collectives().empty())
		gpu_wait(diagnosis, input, window, evidence, budget);
}

}  // namespace etrace::causality
