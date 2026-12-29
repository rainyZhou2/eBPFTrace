#include "causality/replay_evidence.h"
#include <algorithm>
#include "analysis/storage_io.h"
#include "causality/rules.h"
#include "platform/hex.h"

namespace etrace::causality::detail {
bool measured_exit(const v1::ReplayGate& gate) {
	return gate.complete() && gate.equivalent() &&
	       (gate.no_cancellation()
	                ? !gate.has_cancellation_barrier_ns()
	                : gate.has_cancellation_barrier_ns() && gate.cancellation_barrier_ns() <= INT64_MAX);
}

bool verified_pool_member(const v1::Event& event) {
	const auto& pool = event.replay_resource();
	return event.has_replay_release_ns() && stable(pool.pool()) && pool.pool().scope() == event.host_id() &&
	       has_resource(event, pool.pool()) && pool.capacity() &&
	       pool.discipline() == v1::ReplayResource::FIFO_PRIORITY && pool.members_complete() &&
	       pool.initially_empty() && pool.no_external_occupancy() && pool.non_preemptive() &&
	       pool.service_excludes_queueing();
}

namespace {
bool exact(const v1::ClockStamp& t) {
	return t.has_normalized_ns() && t.has_uncertainty_ns() && !t.uncertainty_ns();
}
bool predicate_race(const v1::Event& e) {
	return e.has_wait() && (e.wait().mode() == v1::ANY || e.wait().mode() == v1::QUORUM);
}

bool bind_wait(Solved& result, const Window& window, size_t i, size_t& remaining, const SolveBudget& budget,
               std::map<size_t, size_t>& thresholds, bool expanded) {
	const auto& event = *result.events[i];
	const auto& wait = event.wait();
	const auto& gate = wait.replay_gate();
	const size_t k = wait.mode() == v1::ANY ? 1 : wait.quorum();
	const auto& parents = result.graph[i].prerequisites;
	if (!k || (!expanded && parents.size() != k) || wait.outcome() != v1::SATISFIED || !measured_exit(gate) ||
	    wait.completion_relation() != v1::EXECUTION_ORDER || !exact(wait.end()) || !exact(event.stamp()) ||
	    gate.candidates_size() != wait.prerequisites_size() || static_cast<size_t>(event.dependencies_size()) != k)
		return false;
	std::map<EventKey, ResourceKey> selected;
	for (const auto& dependency : event.dependencies()) {
		if (dependency.relation() != v1::EXECUTION_ORDER ||
		    !selected.emplace(key(dependency.prerequisite()), key(dependency.resource())).second)
			return false;
	}
	std::set<size_t> winners(parents.begin(), parents.end());
	std::set<ResourceKey> required;
	for (auto& r : wait.prerequisites())
		if (!stable(r) || r.kind() != "execution_fence" || !required.insert(key(r)).second)
			return false;
	std::set<EventKey> seen;
	int64_t latest = INT64_MIN, earliest = INT64_MAX;
	for (auto& ref : gate.candidates()) {
		const auto* e = window.find_event(key(ref));
		if (!e || budget.interrupted() || !seen.insert(key(ref)).second || !window.contains_interval(*e) ||
		    e->host_id() != event.host_id() || e->job_id() != event.job_id() || e->has_actor() ||
		    !exact(e->stamp()) || e->stamp().normalized_ns() < event.stamp().normalized_ns() ||
		    (!e->has_replay_resource() &&
		     (e->replay_release_ns() || e->stamp().normalized_ns() != event.stamp().normalized_ns())) ||
		    (e->has_replay_resource() && (!verified_pool_member(*e) || predicate_race(*e))))
			return false;
		const bool nested = predicate_race(*e);
		if (!nested && (e->execution().kind() != v1::RESOURCE_SERVICE ||
		                !e->execution().predecessors_complete() || e->dependencies_size()))
			return false;
		const auto& finish = nested ? e->wait().end() : e->execution().end();
		if (!exact(finish))
			return false;
		auto duration = elapsed(e->stamp(), finish);
		if (!duration || !*duration ||
		    *duration != distance(e->stamp().normalized_ns(), finish.normalized_ns()))
			return false;
		const v1::Identity* fence = nullptr;
		for (auto& r : e->resources())
			if (r.kind() == "execution_fence" && (!nested || required.contains(key(r)))) {
				if (fence || !required.erase(key(r)) || !has_resource(event, r) ||
				    !window.lifecycle_allows(*e, r) || !window.lifecycle_allows(event, r))
					return false;
				fence = &r;
			}
		if (!fence)
			return false;
		auto pos = result.positions.find(key(ref));
		auto chosen = selected.find(key(ref));
		if (chosen != selected.end()) {
			if (chosen->second != key(*fence))
				return false;
			selected.erase(chosen);
			latest = std::max(latest, finish.normalized_ns());
			if (!expanded) {
				if (pos == result.positions.end() || !winners.erase(pos->second))
					return false;
				continue;
			}
		} else {
			earliest = std::min(earliest, finish.normalized_ns());
		}
		if (!remaining || pos != result.positions.end() || result.events.size() >= budget.max_events)
			return false;
		--remaining;
		const auto index = result.events.size();
		result.positions.emplace(key(ref), index);
		result.events.push_back(e);
		result.graph.push_back({*duration, {}});
		result.graph[i].prerequisites.push_back(index);
	}
	if (!selected.empty() || !winners.empty() || !required.empty() || latest > earliest ||
	    latest > wait.end().normalized_ns() ||
	    distance(latest, wait.end().normalized_ns()) != gate.cancellation_barrier_ns() ||
	    (wait.has_timeout_ns() &&
	     distance(event.stamp().normalized_ns(), wait.end().normalized_ns()) >= wait.timeout_ns()))
		return false;
	for (const auto& cost : gate.winner_costs()) {
		const auto* winner = window.find_event(key(cost.winner()));
		if (!winner || (end(*winner) && end(*winner)->normalized_ns() == latest &&
		                cost.cancellation_ns() != gate.cancellation_barrier_ns()))
			return false;
	}
	result.graph[i].duration = gate.cancellation_barrier_ns();
	thresholds.emplace(i, k);
	return true;
}

std::optional<int64_t> bind_storage_chain(Solved& result, const Window& window, const v1::Event& service, size_t child,
                                          bool selected, size_t& remaining, const SolveBudget& budget) {
	using IO = v1::StorageIO;
	auto* work = &service;
	while (work) {
		const auto& io = work->storage_io();
		if (budget.interrupted() || !window.contains_interval(*work) ||
		    (work->has_replay_resource() &&
		     (work != &service || !verified_pool_member(*work) || io.attempt() != 1 || io.has_retry_after() ||
		      !io.accepted().empty())) ||
		    (!work->has_replay_resource() && work->replay_release_ns()) || work->dependencies_size() ||
		    work->has_actor() || (io.phase() != IO::DEVICE_QUEUE && io.phase() != IO::DEVICE_SERVICE) ||
		    !exact(work->stamp()) || !exact(io.end()) || (io.has_retry_after() && !io.accepted().empty()))
			return {};
		const auto length = elapsed(work->stamp(), io.end());
		uint64_t cost = 0;
		if (!length || *length != distance(work->stamp().normalized_ns(), io.end().normalized_ns()) ||
		    !add_duration(*length, io.backoff_ns(), cost) || (!io.has_retry_after() && io.backoff_ns()))
			return {};
		std::set<std::string> reasons;
		auto parents = storage_dependencies(window, *work, reasons);
		if (work != &service && io.phase() == IO::DEVICE_SERVICE && io.outcome() != v1::SATISFIED)
			reasons.erase("failed_storage_attempt");
		if (!reasons.empty() || parents.size() > 1)
			return {};
		auto position = result.positions.find(key(work->id()));
		if (selected) {
			const auto& links = result.graph[child].prerequisites;
			if (position == result.positions.end() || links.size() != 1 ||
			    links.front() != position->second)
				return {};
			child = position->second;
			if (result.graph[child].duration != length ||
			    result.graph[child].prerequisites.size() != parents.size())
				return {};
			result.graph[child].duration = cost;
		} else {
			if (position != result.positions.end() || result.events.size() >= budget.max_events ||
			    !remaining)
				return {};
			--remaining;
			const auto index = result.events.size();
			result.positions.emplace(key(work->id()), index);
			result.events.push_back(work);
			result.graph.push_back({cost, {}});
			result.graph[child].prerequisites.push_back(index);
			child = index;
		}
		if (parents.empty()) {
			if (io.attempt() != 1 || io.has_retry_after() || !io.accepted().empty())
				return {};
			return work->stamp().normalized_ns();
		}
		const auto* previous = window.find_event(key(parents.front().prerequisite()));
		if (!previous || !previous->storage_io().has_end() ||
		    previous->storage_io().end().normalized_ns() > work->stamp().normalized_ns() ||
		    distance(previous->storage_io().end().normalized_ns(), work->stamp().normalized_ns()) !=
		            io.backoff_ns())
			return {};
		work = previous;
	}
	return {};
}

bool race(const v1::Event* e) {
	if (predicate_race(*e))
		return true;
	const auto& io = e->storage_io();
	return (io.phase() == v1::StorageIO::EC_DECODE || io.phase() == v1::StorageIO::COMMIT) &&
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
	if (input.targeted_slice() || result.events.size() > result.graph.size() ||
	    result.graph.size() > budget.max_events)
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
	const auto extra = result.graph.size() - count;
	std::vector<DagNode> gates;
	std::vector<std::pair<size_t, size_t>> references;
	if (extra) {
		for (size_t i = 0; i < count; ++i) {
			const auto& parents = result.graph[i].prerequisites;
			for (size_t j = 0; j < parents.size(); ++j)
				if (parents[j] >= count)
					references.emplace_back(i, j);
		}
		for (size_t i = count; i < result.graph.size(); ++i)
			gates.emplace_back(std::move(result.graph[i]));
		result.graph.resize(count);
	}
	for (size_t i = 0; i < result.events.size(); ++i) {
		const auto& commit = *result.events[i];
		if (!race(&commit))
			continue;
		if (predicate_race(commit)) {
			if (!bind_wait(result, window, i, remaining, budget, thresholds, i >= count))
				return false;
			continue;
		}
		const auto& io = commit.storage_io();
		const auto& gate = io.replay_gate();
		if (!measured_exit(gate) || gate.candidates_size() < io.accepted_size() || !io.required() ||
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
			if (a.accepted_size() != 1 || ack->dependencies_size() || ack->has_actor() || a.has_end())
				return false;
			const auto* service = window.find_event(key(a.accepted(0)));
			if (!service || !window.contains_interval(*service) ||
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
			const bool selected = observed.erase(key(ref));
			auto parent = result.positions.find(key(ref));
			if (selected != (parent != result.positions.end()))
				return false;
			size_t child = selected ? parent->second : i;
			if (!selected && !gate.winner_costs().empty()) {
				if (!remaining || result.events.size() >= budget.max_events)
					return false;
				--remaining;
				child = result.events.size();
				result.positions.emplace(key(ref), child);
				result.events.push_back(ack);
				result.graph.push_back({0, {}});
				result.graph[i].prerequisites.push_back(child);
			}
			auto begin = bind_storage_chain(result, window, *service, child, selected, remaining, budget);
			if (!begin || (ack_overhead && *ack_overhead != overhead))
				return false;
			if (!service->has_replay_resource()) {
				if (common_start && *common_start != *begin)
					return false;
				common_start = begin;
			}
			ack_overhead = overhead;
			if (selected)
				latest_winner = std::max(latest_winner, end.normalized_ns());
			else
				earliest_loser = std::min(earliest_loser, end.normalized_ns());
		}
		if (!observed.empty() || earliest_loser < latest_winner)
			return false;
		for (const auto& cost : gate.winner_costs()) {
			const auto* winner = window.find_event(key(cost.winner()));
			if (!winner || !ack_overhead || !exact(winner->stamp()) ||
			    (winner->stamp().normalized_ns() >= latest_winner &&
			     distance(latest_winner, winner->stamp().normalized_ns()) == *ack_overhead &&
			     cost.cancellation_ns() != gate.cancellation_barrier_ns()))
				return false;
		}
		if (gate.has_cancellation_barrier_ns()) {
			uint64_t exit_cost;
			if (!ack_overhead || !exact(commit.stamp()) || latest_winner > commit.stamp().normalized_ns() ||
			    !add_duration(*ack_overhead, gate.cancellation_barrier_ns(), exit_cost) ||
			    distance(latest_winner, commit.stamp().normalized_ns()) != exit_cost)
				return false;
			uint64_t duration = 0;
			if (!result.graph[i].duration ||
			    !add_duration(*result.graph[i].duration, gate.cancellation_barrier_ns(), duration))
				return false;
			result.graph[i].duration = duration;
		}
		thresholds.emplace(i, io.required());
	}
	if (result.events.size() > budget.max_events - extra)
		return false;
	const auto inserted = result.events.size() - count;
	for (const auto& [child, pos] : references)
		result.graph[child].prerequisites[pos] += inserted;
	for (auto& node : gates) {
		for (auto& parent : node.prerequisites)
			if (parent >= count)
				parent += inserted;
		result.graph.emplace_back(std::move(node));
	}
	return true;
}

bool progress_modeled(const Solved& result, size_t node) {
	const auto& e = *result.events[node];
	if (e.has_collective() && e.collective().phase() == v1::DEVICE_COMPLETE) {
		if (const auto* scope = local_resource(e, "nccl_copy_scope")) {
			if (!stable(*scope) || !exact(e.stamp()))
				return false;
			uint64_t bytes = 0;
			const bool send = e.collective().role() == v1::CollectiveActivity::SEND;
			for (auto position : result.graph[node].prerequisites) {
				if (position >= result.events.size())
					continue;
				const auto& work = *result.events[position];
				if (!has_resource(work, *scope))
					continue;
				const auto moved = peer_copy_bytes(work, send);
				if (!moved || moved > e.collective().bytes() - bytes ||
				    work.activity().activity_kind() != "communication_progress" ||
				    !exact(work.stamp()) || !exact(work.activity().end()) ||
				    !result.graph[position].duration.value_or(0))
					return false;
				bytes += moved;
			}
			return bytes && bytes == e.collective().bytes();
		}
	}
	auto verified = [&](const v1::EventId& ref) {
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
	};
	if (e.has_collective() && e.collective().progress_services_size())
		return std::ranges::all_of(e.collective().progress_services(), verified);
	return verified(e.has_activity() ? e.activity().progress_service() : e.collective().progress_service());
}

void allocation_delta(const Solved& result, const std::vector<uint64_t>& baseline,
                      const std::vector<uint64_t>& scenario, const std::vector<uint64_t>& durations,
                      const std::map<size_t, uint64_t>& reductions, v1::Simulation& simulation) {
	using Interval = std::pair<uint64_t, uint64_t>;
	struct Lease {
		const v1::DeviceAllocation* terms = nullptr;
		uint64_t previous = 0, next = 0;
	};
	std::map<std::pair<ResourceKey, std::string_view>, Lease> leases;
	std::string_view digest, scope;
	for (size_t i = 0; i < result.events.size(); ++i) {
		const auto& e = *result.events[i];
		const auto* gpu = device(e);
		if (!e.has_allocation()) {
			if (gpu && e.has_activity())
				return;
			continue;
		}
		const auto& a = e.allocation();
		if (!a.complete() || !gpu || key(*gpu) != key(a.device()) || a.allocation_id().empty() ||
		    a.allocation_id().size() > 128 || a.billing_scope().empty() || a.billing_scope().size() > 128 ||
		    !is_lower_hex(a.model_digest(), 64) || a.begin_ns() >= a.end_ns() ||
		    (!digest.empty() && (digest != a.model_digest() || scope != a.billing_scope())) ||
		    i >= baseline.size() || i >= scenario.size() || baseline[i] > a.end_ns() ||
		    baseline[i] < a.begin_ns() || scenario[i] < a.begin_ns() ||
		    (!a.release_on_completion() && scenario[i] > a.end_ns()))
			return;
		if (i >= durations.size() || baseline[i] - a.begin_ns() < durations[i])
			return;
		const auto change = reductions.find(i);
		const uint64_t reduction = change == reductions.end() ? 0 : change->second;
		if (durations[i] < reduction || scenario[i] - a.begin_ns() < durations[i] - reduction)
			return;
		digest = a.model_digest();
		scope = a.billing_scope();
		auto& lease = leases[{key(*gpu), a.allocation_id()}];
		if (lease.terms && (lease.terms->begin_ns() != a.begin_ns() || lease.terms->end_ns() != a.end_ns() ||
		                    lease.terms->release_on_completion() != a.release_on_completion()))
			return;
		lease.terms = &a;
		lease.previous = std::max(lease.previous, baseline[i]);
		lease.next = std::max(lease.next, scenario[i]);
	}
	if (leases.empty())
		return;
	std::map<ResourceKey, std::pair<std::vector<Interval>, std::vector<Interval>>> spans;
	for (auto& [id, lease] : leases) {
		const auto& a = *lease.terms;
		if (a.release_on_completion() && lease.previous != a.end_ns())
			return;
		auto& [before, after] = spans[id.first];
		before.emplace_back(a.begin_ns(), a.end_ns());
		after.emplace_back(a.begin_ns(), a.release_on_completion() ? lease.next : a.end_ns());
	}
	auto length = [](std::vector<Interval>& intervals) {
		std::ranges::sort(intervals);
		uint64_t last = 0, total = 0;
		for (auto [begin, end] : intervals)
			if (end > last) {
				total += end - std::max(last, begin);
				last = end;
			}
		return total;
	};
	std::map<std::string_view, __int128> deltas;
	for (auto& [id, pair] : spans)
		deltas[std::get<0>(id)] += static_cast<__int128>(length(pair.first)) - length(pair.second);
	for (auto& [_, delta] : deltas)
		if (delta < INT64_MIN || delta > INT64_MAX)
			return;
	simulation.set_allocation_model_digest(std::string(digest));
	for (auto& [kind, delta] : deltas) {
		if (kind == "gpu")
			simulation.set_gpu_allocated_delta_ns(static_cast<int64_t>(delta));
		else
			simulation.set_partition_allocated_delta_ns(static_cast<int64_t>(delta));
	}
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
		if (name != "cuda_kernel" && name != "cuda_memcpy" && name != "cuda_memset" &&
		    !(name == "communication_progress" && local_resource(e, "nccl_copy_scope")))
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
