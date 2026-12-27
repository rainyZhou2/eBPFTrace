#include "causality/replay_evidence.h"
#include <algorithm>
#include "analysis/storage_io.h"

namespace etrace::causality::detail {
namespace {
bool exact(const v1::ClockStamp& t) {
	return t.has_normalized_ns() && t.has_uncertainty_ns() && !t.uncertainty_ns();
}
bool race(const v1::Event* e) {
	const auto& io = e->storage_io();
	return io.phase() == v1::StorageIO::COMMIT &&
	       (io.acknowledgement() == v1::ANY || io.acknowledgement() == v1::QUORUM);
}
const v1::Identity* device(const v1::Event& e) {
	const v1::Identity* result = nullptr;
	for (auto& r : e.resources()) {
		if (r.kind() != "gpu" && r.kind() != "gpu_partition")
			continue;
		if (!stable(r) || r.scope() != e.host_id() || result)
			return nullptr;
		result = &r;
	}
	return result;
}
}  // namespace
bool bind_replica_races(Solved& result, const v1::WindowInput& input, const SolveBudget& budget,
                        std::map<size_t, size_t>& thresholds) {
	if (!std::ranges::any_of(result.events, race))
		return true;
	if (input.targeted_slice() || result.events.size() != result.graph.size() ||
	    std::ranges::any_of(result.events, [](auto* e) { return e->has_replay_resource(); }))
		return false;
	v1::Diagnosis checks;
	Window window(input, budget, checks);
	if (window.incomplete_index || window.incomplete_candidates || !window.gaps.empty() || checks.truncated())
		return false;
	size_t remaining = budget.max_edges;
	for (auto& node : result.graph) {
		if (node.prerequisites.size() > remaining)
			return false;
		remaining -= node.prerequisites.size();
	}
	const auto count = result.events.size();
	for (size_t i = 0; i < count; ++i) {
		const auto& commit = *result.events[i];
		if (!race(&commit))
			continue;
		const auto& io = commit.storage_io();
		const auto& gate = io.replay_gate();
		if (!gate.complete() || !gate.no_cancellation() || !gate.equivalent() ||
		    gate.candidates_size() < io.accepted_size() || !io.required() ||
		    io.accepted_size() != static_cast<int>(io.required()) ||
		    io.accepted_size() != static_cast<int>(result.graph[i].prerequisites.size()))
			return false;
		std::set<EventKey> observed;
		for (auto& ref : io.accepted())
			observed.insert(key(ref));
		std::set<ResourceKey> targets;
		std::set<std::string_view> fragments;
		std::optional<int64_t> common_start;
		std::optional<uint64_t> ack_overhead;
		int64_t latest_winner = INT64_MIN, earliest_loser = INT64_MAX;
		for (auto& ref : gate.candidates()) {
			auto* ack = window.find_event(key(ref));
			if (budget.interrupted() || !ack || !equivalent_ack(window, *ack, commit) ||
			    !exact(ack->stamp()) || ack->has_replay_resource() || ack->replay_release_ns())
				return false;
			auto& a = ack->storage_io();
			const auto* service = window.find_event(key(a.accepted(0)));
			if (!service || service->storage_io().has_retry_after() ||
			    service->storage_io().attempt() != 1 || service->has_replay_resource() ||
			    service->replay_release_ns() || !window.contains_interval(*service) ||
			    !storage_binding(window, *service, *ack, a.target()) ||
			    !targets.insert(key(a.target())).second ||
			    (io.acknowledgement() == v1::QUORUM &&
			     (a.fragment_id().empty() || !fragments.insert(a.fragment_id()).second)))
				return false;
			const auto& start = service->stamp();
			const auto& end = service->storage_io().end();
			const auto duration = elapsed(start, end);
			if (!exact(start) || !exact(end) || !duration || !*duration ||
			    *duration != distance(start.normalized_ns(), end.normalized_ns()) ||
			    end.normalized_ns() > ack->stamp().normalized_ns())
				return false;
			const auto overhead = distance(end.normalized_ns(), ack->stamp().normalized_ns());
			if ((common_start && *common_start != start.normalized_ns()) ||
			    (ack_overhead && *ack_overhead != overhead))
				return false;
			common_start = start.normalized_ns();
			ack_overhead = overhead;
			if (observed.erase(key(ref))) {
				latest_winner = std::max(latest_winner, end.normalized_ns());
				continue;
			}
			earliest_loser = std::min(earliest_loser, end.normalized_ns());
			if (result.positions.contains(key(service->id())) ||
			    result.events.size() >= budget.max_events || !remaining)
				return false;
			--remaining;
			const auto pos = result.events.size();
			result.positions.emplace(key(service->id()), pos);
			result.events.push_back(service);
			result.graph.push_back({*duration, {}});
			result.graph[i].prerequisites.push_back(pos);
		}
		if (!observed.empty() || earliest_loser < latest_winner)
			return false;
		thresholds.emplace(i, io.required());
	}
	return true;
}

bool progress_modeled(const Solved& result, size_t node) {
	const auto& e = *result.events[node];
	const auto& ref = e.has_activity() ? e.activity().progress_service() : e.collective().progress_service();
	if (!valid(ref))
		return false;
	const auto pos = result.positions.find(key(ref));
	if (pos == result.positions.end() || pos->second >= result.events.size() ||
	    !result.graph[pos->second].duration.value_or(0))
		return false;
	const auto& work = *result.events[pos->second];
	const auto* gpu = e.has_activity() ? device(e) : &e.collective().device();
	if (!gpu || !stable(*gpu) || !has_resource(work, *gpu) || work.host_id() != e.host_id() ||
	    !work.execution().predecessors_complete() || work.execution().kind() != v1::RESOURCE_SERVICE ||
	    !exact(work.stamp()) || !exact(work.execution().end()) ||
	    !std::ranges::any_of(work.resources(), [&](const auto& r) {
		    return r.kind() == "communication_progress" && stable(r) && has_resource(e, r);
	    }))
		return false;
	const auto& parents = result.graph[node].prerequisites;
	return std::ranges::find(parents, pos->second) != parents.end() &&
	       (!e.has_activity() || work.stamp().normalized_ns() >= e.stamp().normalized_ns()) &&
	       work.execution().end().normalized_ns() <=
	               (e.has_activity() ? e.activity().end() : e.stamp()).normalized_ns();
}

std::optional<uint64_t> gpu_busy_time(const Solved& result, const std::vector<uint64_t>& durations,
                                      const std::vector<uint64_t>& finishes,
                                      const std::map<size_t, uint64_t>& reductions) {
	using Interval = std::pair<uint64_t, uint64_t>;
	std::map<ResourceKey, std::vector<Interval>> intervals;
	std::string_view kind;
	for (size_t i = 0; i < result.events.size(); ++i) {
		const auto& e = *result.events[i];
		const auto& name = e.activity().activity_kind();
		if (name == "cuda_nccl_kernel")
			return {};
		if (name != "cuda_kernel" && name != "cuda_memcpy" && name != "cuda_memset")
			continue;
		auto* gpu = device(e);
		if (!gpu || e.provider() != "etrace-cupti" || (!kind.empty() && kind != gpu->kind()) ||
		    i >= finishes.size() || i >= durations.size())
			return {};
		kind = gpu->kind();
		auto d = durations[i];
		if (auto it = reductions.find(i); it != reductions.end())
			d -= it->second;
		if (d > finishes[i])
			return {};
		intervals[key(*gpu)].emplace_back(finishes[i] - d, finishes[i]);
	}
	if (intervals.empty())
		return {};
	uint64_t total = 0;
	for (auto& [_, spans] : intervals) {
		std::ranges::sort(spans);
		uint64_t last = 0;
		for (auto [begin, end] : spans) {
			if (end <= last)
				continue;
			if (!add_duration(total, end - std::max(last, begin), total))
				return {};
			last = end;
		}
	}
	return total;
}
}  // namespace etrace::causality::detail
