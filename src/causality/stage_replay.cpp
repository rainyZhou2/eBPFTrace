#include "causality/stage_replay.h"

#include <algorithm>
#include <map>
#include <set>
#include <utility>

#include "causality/manifest.h"
#include "causality/solver_policy.h"
#include "core/causality/facts.h"
#include "platform/digest.h"

namespace etrace::causality {
namespace {
v1::Diagnosis rejected(const char* reason) {
	v1::Diagnosis result;
	result.set_status("FAILED");
	result.add_unknown_reasons(reason);
	return result;
}

size_t count(const v1::WindowInput& input) {
	return static_cast<size_t>(input.events_size()) + input.sequence_context_size() +
	       input.lifecycle_context_size();
}

bool eligible(const v1::WindowInput& input, v1::Phase phase) {
	if (!input.has_manifest() || input.begin_ns() < 0 || input.begin_ns() >= input.end_ns() ||
	    input.end_ns() > input.manifest().cutoff_ns() || !valid(input.target()))
		return false;
	bool found = false;
	for (const auto& e : input.events()) {
		if (!valid(e) || e.job_id() != input.job_id())
			return false;
		if (e.has_group_membership() || e.has_topology_binding() || e.has_gap())
			continue;
		const auto& t = start(e);
		if (!t.has_normalized_ns() || t.normalized_ns() >= input.end_ns() ||
		    (t.normalized_ns() < input.begin_ns() &&
		     (!end(e) || !end(e)->has_normalized_ns() || end(e)->normalized_ns() <= input.begin_ns())))
			return false;
		if (key(e.id()) == key(input.target())) {
			const auto range = time_range(t);
			found = e.collective().phase() == phase && e.collective().outcome() == v1::SATISFIED && range &&
			        range->earliest >= input.begin_ns() && range->latest < input.end_ns();
			if (!found)
				return false;
		}
	}
	return found;
}

bool merge_context(v1::WindowInput& input, const v1::WindowInput& preceding) {
	std::map<EventKey, const v1::Event*> known;
	for (const auto& e : input.events())
		known.emplace(key(e.id()), &e);
	v1::WindowInput context;
	for (const auto* slice : {&preceding, &std::as_const(input)}) {
		for (const auto* list : {&slice->lifecycle_context(), &slice->sequence_context()}) {
			for (const auto& event : *list) {
				const auto [it, fresh] = known.emplace(key(event.id()), &event);
				if (!fresh) {
					if (it->second->SerializeAsString() != event.SerializeAsString())
						return false;
					continue;
				}
				if (!event.stamp().has_normalized_ns())
					return false;
				const auto at = event.stamp().normalized_ns();
				if (at >= preceding.begin_ns() && at < input.end_ns())
					return false;
				if (list == &slice->lifecycle_context() || event.has_lifecycle()) {
					if (at >= preceding.begin_ns())
						return false;
					*context.add_lifecycle_context() = event;
				} else
					*context.add_sequence_context() = event;
			}
		}
	}
	input.mutable_lifecycle_context()->Swap(context.mutable_lifecycle_context());
	input.mutable_sequence_context()->Swap(context.mutable_sequence_context());
	return true;
}

bool connected(const v1::Diagnosis& report, const v1::EventId& source) {
	std::set<std::string_view> incoming, outgoing;
	for (const auto& edge : report.aggregate_edges()) {
		if (edge.grade() != v1::SEMANTIC || edge.relation() != v1::RELATION_COLLECTIVE_GATE)
			continue;
		const auto& p = edge.prerequisite();
		const auto& d = edge.dependent();
		if (p.has_event() && key(p.event()) == key(source) && d.has_aggregate_id())
			incoming.insert(d.aggregate_id());
		if (p.has_aggregate_id() && d.has_event() && key(d.event()) == key(report.target()))
			outgoing.insert(p.aggregate_id());
	}
	return std::ranges::any_of(report.aggregate_nodes(), [&](const auto& gate) {
		return gate.complete() && incoming.contains(gate.aggregate_id()) &&
		       outgoing.contains(gate.aggregate_id());
	});
}
}  // namespace

v1::Diagnosis replay_stages(v1::WindowInput preceding, v1::WindowInput current, SolveBudget budget) {
	const auto events = count(preceding) + count(current);
	const auto bytes = preceding.ByteSizeLong() + current.ByteSizeLong();
	if (preceding.truncated() || current.truncated() || preceding.targeted_slice() || current.targeted_slice() ||
	    events > budget.max_events || bytes > budget.max_input_bytes)
		return rejected("window_too_large");
	if (budget.interrupted())
		return rejected("stage_replay_interrupted");
	const auto cutoff = current.manifest().cutoff_ns();
	if (preceding.tenant() != current.tenant() || preceding.job_id() != current.job_id() ||
	    preceding.end_ns() != current.begin_ns() || preceding.manifest().cutoff_ns() != cutoff ||
	    !eligible(preceding, v1::DEVICE_READY) || !eligible(current, v1::DEVICE_COMPLETE) ||
	    preceding.solver_policy().SerializeAsString() != current.solver_policy().SerializeAsString() ||
	    !verify_manifest(preceding) || !restore_solver_policy(current, budget))
		return rejected("incompatible_stage_snapshots");
	if (events > budget.max_events || bytes > budget.max_input_bytes)
		return rejected("window_too_large");
	const auto digest = sha256_hex("stage-replay/v1/" + sha256_hex(preceding.SerializeAsString()) +
	                               sha256_hex(current.SerializeAsString()));
	for (auto& e : *preceding.mutable_events())
		*current.add_events() = std::move(e);
	if (!merge_context(current, preceding))
		return rejected("conflicting_stage_context");
	current.set_begin_ns(preceding.begin_ns());
	current.set_input_cutoff_ns(std::max(preceding.input_cutoff_ns(), current.input_cutoff_ns()));
	current.set_revision(1);
	seal_snapshot(current, cutoff);
	auto result = solve(current, budget);
	if (budget.interrupted())
		return rejected("stage_replay_interrupted");
	if (result.truncated())
		return rejected("window_too_large");
	const auto& coverage = result.coverage();
	if (coverage.rejected_events() || coverage.conflicting_ids() || coverage.sources_with_gaps() ||
	    !connected(result, preceding.target()))
		return rejected("unverified_stage_boundary");
	result.clear_graph_revision();
	result.set_snapshot_ref(digest);
	result.set_snapshot_state("offline_replay");
	*result.mutable_manifest() = current.manifest();
	if (result.ByteSizeLong() > budget.max_result_bytes)
		return rejected("window_too_large");
	return result;
}
}  // namespace etrace::causality
