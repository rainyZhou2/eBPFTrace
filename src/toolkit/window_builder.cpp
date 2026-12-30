#include "toolkit/window_builder.h"

#include <algorithm>
#include <limits>
#include <map>
#include <set>

#include "causality/manifest.h"
#include "causality/solver_policy.h"
#include "core/causality/facts.h"
#include "toolkit/replay_service.h"
#include "toolkit/window_budget.h"

namespace etrace::toolkit {
using namespace causality;
namespace {
namespace f = causality::v1;
using Index = std::map<causality::EventKey, const f::Event*>;

struct Candidate {
	uint64_t duration;
	causality::EventKey key;
};

f::WindowInput select_window(const Index& events, const f::Event& target, const std::string& tenant,
                             const std::string& job, bool truncated, const causality::SolveBudget& budget) {
	f::WindowInput w;
	w.set_tenant(tenant);
	w.set_job_id(job);
	*w.mutable_target() = target.id();
	w.set_revision(1);
	pin_solver_policy(w, budget);
	WindowBudget structure;
	if (!structure.admit(w.target()) || !structure.admit(w.solver_policy()))
		throw Limit("window metadata exceeds structure budget");
	size_t used = w.ByteSizeLong() + 1024;
	if (used >= budget.max_input_bytes)
		throw Limit("window budget exhausted");
	std::set<causality::EventKey> selected;
	int64_t lo = INT64_MAX, hi = INT64_MIN;
	auto include = [&](const f::Event& e) {
		checkpoint(budget);
		if (selected.contains(key(e.id())))
			return;
		auto bytes = e.ByteSizeLong() + 6;
		if (selected.size() >= budget.max_events || bytes > budget.max_input_bytes - used ||
		    !structure.admit(e)) {
			truncated = true;
			return;
		}
		selected.insert(key(e.id()));
		used += bytes;
		for (auto* stamp : {&e.stamp(), end(e)}) {
			if (!stamp)
				continue;
			if (auto range = time_range(*stamp)) {
				lo = std::min(lo, range->earliest);
				hi = std::max(hi, range->latest);
			} else if (stamp->has_normalized_ns()) {
				lo = std::min(lo, stamp->normalized_ns());
				hi = std::max(hi, stamp->normalized_ns());
			}
		}
		*w.add_events() = e;
	};
	include(target);
	if (w.events().empty())
		throw Limit("target exceeds window budget");
	for (int i = 0; i < w.events_size(); ++i) {
		for (const auto& d : w.events(i).dependencies()) {
			for (auto* id : {&d.prerequisite(), &d.via_gate()}) {
				auto it = events.find(key(*id));
				if (it != events.end())
					include(*it->second);
			}
		}
	}
	for (const auto& [id, e] : events)
		if (window_context(*e))
			include(*e);
	for (const auto& [id, e] : events)
		include(*e);
	if (lo > hi || hi == INT64_MAX)
		throw InvalidInput("unbounded event time");
	w.set_begin_ns(lo);
	w.set_end_ns(hi + 1);
	w.set_input_cutoff_ns(hi + 1);
	w.set_truncated(truncated);
	w.set_targeted_slice(selected.size() < events.size());
	seal_snapshot(w, w.input_cutoff_ns());
	auto limits = budget;
	if (w.ByteSizeLong() > limits.max_input_bytes)
		throw Limit("sealed window exceeds budget");
	if (!w.has_manifest() || !w.has_solver_policy() || !verify_manifest(w) || !restore_solver_policy(w, limits))
		throw InvalidInput("cannot seal window");
	return w;
}
}  // namespace

bool window_context(const f::Event& event) {
	return event.has_lifecycle() || event.has_gap() || event.has_capabilities() || event.has_group_membership() ||
	       event.has_topology_binding() || event.has_coverage_manifest();
}

std::optional<uint64_t> target_duration(const f::Event& e) {
	if (!valid(e) || !(e.has_wait() || e.has_observation() || !latency_kind(e).empty()) || !end(e))
		return {};
	const auto& finish = *end(e);
	auto a = time_range(e.stamp()), b = time_range(finish);
	const bool local = e.stamp().has_normalized_ns() && finish.has_normalized_ns() &&
	                   !e.stamp().has_uncertainty_ns() && !finish.has_uncertainty_ns() &&
	                   e.stamp().normalized_ns() <= finish.normalized_ns() && finish.normalized_ns() < INT64_MAX;
	if (!local && (!a || !b || a->earliest > b->latest || b->latest == INT64_MAX))
		return {};
	return elapsed(e.stamp(), finish);
}

std::vector<f::WindowInput> build_windows(const std::vector<f::FactBatch>& batches, const std::string& tenant,
                                          const std::string& job, const f::EventId& target, bool truncated,
                                          const causality::SolveBudget& budget) {
	if (tenant.empty() || tenant.size() > 256 || job.empty() || job.size() > 256 ||
	    (target.ByteSizeLong() && !valid(target)))
		throw InvalidInput("invalid scope or target");
	const bool explicit_target = valid(target);
	Index index;
	std::vector<Candidate> candidates;
	for (const auto& batch : batches)
		for (const auto& e : batch.events()) {
			checkpoint(budget);
			if (e.job_id() != job || !valid(e.id()))
				throw InvalidInput("invalid event scope");
			auto [it, added] = index.emplace(key(e.id()), &e);
			if (!added) {
				if (it->second->SerializeAsString() != e.SerializeAsString())
					throw InvalidInput("conflicting_event_ids");
				continue;
			}
			if (index.size() > 200000)
				throw Limit("event index limit");
			if (explicit_target) {
				if (key(e.id()) == key(target) && valid(e))
					candidates.push_back({0, key(e.id())});
			} else if (auto duration = target_duration(e))
				candidates.push_back({*duration, key(e.id())});
		}
	if (explicit_target && candidates.empty())
		throw InvalidInput("target_not_observed");
	std::sort(candidates.begin(), candidates.end(),
	          [](auto a, auto b) { return a.duration == b.duration ? a.key < b.key : a.duration > b.duration; });
	std::vector<f::WindowInput> out;
	for (size_t i = 0; i < std::min<size_t>(3, candidates.size()); ++i) {
		out.push_back(select_window(index, *index.at(candidates[i].key), tenant, job, truncated, budget));
	}
	return out;
}
}  // namespace etrace::toolkit
