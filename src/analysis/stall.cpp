#include "analysis/stall.h"

#include <algorithm>
#include <optional>
#include <ranges>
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

// Conservative outer envelope [earliest, latest] for busy GPU compute/transfer activity:
// any uncertain overlap with a DeviceStall claim still contradicts and rejects idle loss.
std::optional<Interval> outer_activity_interval(const v1::Event& event, const v1::WindowInput& input) {
	const auto* finish = end(event);
	if (!finish || !elapsed(start(event), *finish)) {
		return {};
	}
	const auto& s = start(event);
	if (!s.has_normalized_ns() || !finish->has_normalized_ns() || s.normalized_ns() < input.begin_ns() ||
	    finish->normalized_ns() > input.end_ns()) {
		return {};
	}
	auto a = time_range(s);
	auto b = time_range(*finish);
	if (!a || !b || a->earliest > b->latest) {
		return {};
	}
	const int64_t lo = std::max(a->earliest, input.begin_ns());
	const int64_t hi = std::min(b->latest, input.end_ns());
	if (lo > hi) {
		return {};
	}
	return Interval{lo, hi};
}

struct BoundedStall {
	Interval outer;
	Interval inner;
};

// Conservative DeviceStall bounds: outer [a->earliest, b->latest] is checked against window,
// blocked boundary, and busy GPU work overlap; inner [a->latest, b->earliest] is summed as
// the proven lower bound on wasted GPU time. When uncertainty_ns == 0, outer == inner.
std::optional<BoundedStall> proven_stall_interval(const v1::Event& event, const v1::WindowInput& input) {
	const auto* finish = end(event);
	if (!finish || !elapsed(start(event), *finish)) {
		return {};
	}
	auto a = time_range(start(event));
	auto b = time_range(*finish);
	if (!a || !b || a->earliest > b->latest || a->latest > b->earliest || a->earliest < input.begin_ns() ||
	    b->latest > input.end_ns()) {
		return {};
	}
	return BoundedStall{Interval{a->earliest, b->latest}, Interval{a->latest, b->earliest}};
}

void merge(Intervals& intervals) {
	std::ranges::sort(intervals);
	size_t count = 0;
	for (const auto& interval : intervals) {
		if (count && interval.first <= intervals[count - 1].second) {
			intervals[count - 1].second = std::max(intervals[count - 1].second, interval.second);
		} else {
			intervals[count++] = interval;
		}
	}
	intervals.resize(count);
}

template <class Key>
std::optional<uint64_t> total(std::map<Key, Intervals>& groups) {
	uint64_t sum = 0;
	for (auto& [_, intervals] : groups) {
		merge(intervals);
		for (auto [begin, end] : intervals) {
			if (!add_duration(sum, distance(begin, end), sum)) {
				return {};
			}
		}
	}
	return groups.empty() ? std::nullopt : std::optional(sum);
}

using Link = std::pair<EventKey, EventKey>;
using DeviceKey = std::pair<std::string_view, ResourceKey>;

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

bool overlaps(const Intervals& work, Interval candidate) {
	auto found = std::upper_bound(work.begin(), work.end(), candidate.first,
	                              [](auto begin, const auto& interval) { return begin < interval.second; });
	return found != work.end() && found->first < candidate.second;
}

void gpu_loss(v1::Diagnosis& out, const v1::WindowInput& input, const std::map<EventKey, const v1::Event*>& events,
              std::set<EventKey>& evidence) {
	std::set<Link> links;
	for (const auto& collective : out.collectives()) {
		if (collective.descriptor_conflict() || collective.incomplete() ||
		    !collective.missing_ranks().empty()) {
			return;
		}
		for (const auto& edge : collective.propagation()) {
			links.emplace(key(edge.prerequisite()), key(edge.dependent()));
		}
	}
	if (links.empty() || out.truncated() || out.coverage().sources_with_gaps() ||
	    out.coverage().rejected_events() || out.coverage().conflicting_ids()) {
		return;
	}

	std::map<DeviceKey, Intervals> work;
	std::set<DeviceKey> unknown_work;
	for (const auto& [_, event] : events) {
		if (!event->has_activity()) {
			continue;
		}
		const auto& kind = event->activity().activity_kind();
		if (kind == "cuda_nccl_kernel" || kind == "cuda_api" || kind == "cuda_sync") {
			continue;
		}
		for (const auto& resource : event->resources()) {
			if (stable(resource) && (resource.kind() == "gpu" || resource.kind() == "gpu_partition")) {
				auto device = DeviceKey{event->host_id(), key(resource)};
				if (auto interval = outer_activity_interval(*event, input)) {
					work[device].push_back(*interval);
				} else {
					unknown_work.insert(device);
				}
			}
		}
	}
	for (auto& [_, intervals] : work) {
		merge(intervals);
	}

	std::map<DeviceKey, Intervals> idle;
	std::map<DeviceKey, bool> physical_modes;
	std::map<DeviceKey, DeviceKey> physical_parents;
	std::set<Link> covered;
	std::set<EventKey> supports;
	for (const auto& [id, event] : events) {
		if (!event->has_device_stall()) {
			continue;
		}
		const auto& stall = event->device_stall();
		Link link{key(stall.upstream_phase()), key(stall.blocked_phase())};
		if (!links.contains(link)) {
			continue;
		}
		const auto& blocked = *events.at(link.second);
		const auto& device_id = stall.device();
		const auto& parent_id = stall.physical_device();
		const bool partition = device_id.kind() == "gpu_partition";
		if (!stall.activity_coverage_complete() || !stable(device_id) || !stable(parent_id) ||
		    (device_id.kind() != "gpu" && !partition) || parent_id.kind() != "gpu" ||
		    (!partition && key(device_id) != key(parent_id)) || event->host_id() != blocked.host_id() ||
		    !stable(blocked.collective().device()) || key(blocked.collective().device()) != key(device_id)) {
			return;
		}
		auto device = DeviceKey{event->host_id(), key(device_id)};
		auto physical = DeviceKey{event->host_id(), key(parent_id)};
		const auto& upstream = *events.at(link.first);
		const auto& origin = upstream.collective().device();
		if (upstream.host_id() == blocked.host_id() &&
		    (!stable(origin) || key(origin) == key(device_id) || key(origin) == key(parent_id)))
			return;
		if (physical_parents.emplace(device, physical).first->second != physical)
			return;
		auto [mode, inserted] = physical_modes.emplace(physical, partition);
		const auto stall_bounds = proven_stall_interval(*event, input);
		const auto boundary = time_range(start(blocked));
		if ((!inserted && mode->second != partition) || !stall_bounds || !boundary ||
		    stall_bounds->outer.second > boundary->earliest || unknown_work.contains(device) ||
		    (partition && unknown_work.contains(physical)) ||
		    (work.contains(device) && overlaps(work.at(device), stall_bounds->outer)) ||
		    (partition && work.contains(physical) && overlaps(work.at(physical), stall_bounds->outer))) {
			return;
		}
		idle[device].push_back(stall_bounds->inner);
		covered.insert(link);
		supports.insert(id);
	}
	if (covered == links) {
		if (auto loss = total(idle)) {
			out.set_peer_gpu_impact_ns(*loss);
			evidence.insert(supports.begin(), supports.end());
		}
	}
}

}  // namespace

void measure_stalls(v1::Diagnosis& diagnosis, const v1::WindowInput& input,
                    const std::map<EventKey, const v1::Event*>& events, std::set<EventKey>& evidence) {
	cpu_wait(diagnosis, input, events);
	gpu_loss(diagnosis, input, events, evidence);
}

}  // namespace etrace::causality
