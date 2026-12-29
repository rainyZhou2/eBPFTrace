#include "causality/stage_replay.h"

#include <algorithm>
#include <map>
#include <set>
#include <utility>
#include <vector>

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

size_t read_units(const v1::WindowInput& part) {
	auto units = count(part);
	for (const auto& event : part.events())
		units += static_cast<size_t>(event.group_membership().mappings_size());
	return units;
}

bool valid_events(const v1::WindowInput& input, std::optional<v1::Phase> phase) {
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
			found = phase && e.collective().phase() == *phase &&
			        e.collective().outcome() == v1::SATISFIED && range &&
			        range->earliest >= input.begin_ns() && range->latest < input.end_ns();
			if (!found)
				return false;
		}
	}
	return !phase || found;
}

bool eligible(const v1::WindowInput& input, v1::Phase phase) {
	return input.has_manifest() && input.begin_ns() >= 0 && input.begin_ns() < input.end_ns() &&
	       input.end_ns() <= input.manifest().cutoff_ns() && valid(input.target()) && valid_events(input, phase);
}

bool merge_context(v1::WindowInput& input, const std::vector<const v1::WindowInput*>& slices) {
	std::map<EventKey, const v1::Event*> known;
	for (const auto& e : input.events())
		known.emplace(key(e.id()), &e);
	v1::WindowInput context;
	for (const auto* slice : slices) {
		for (const auto* list : {&slice->lifecycle_context(), &slice->sequence_context()}) {
			for (const auto& event : *list) {
				if (!valid(event) || event.job_id() != input.job_id() ||
				    (list == &slice->lifecycle_context() && !event.has_lifecycle()))
					return false;
				const auto [it, fresh] = known.emplace(key(event.id()), &event);
				if (!fresh) {
					if (it->second->SerializeAsString() != event.SerializeAsString())
						return false;
					continue;
				}
				if (!event.stamp().has_normalized_ns())
					return false;
				const auto at = event.stamp().normalized_ns();
				if (at >= input.begin_ns() && at < input.end_ns())
					return false;
				if (list == &slice->lifecycle_context() || event.has_lifecycle()) {
					if (at >= input.begin_ns())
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

constexpr int64_t kStageNs = 300'000'000'000LL;
constexpr int64_t kMaxStages = 12;

struct Anchors {
	std::map<EventKey, size_t> ready, completed;

	void record(const v1::WindowInput& stage, const v1::Event& event, size_t ordinal) {
		if (!event.has_collective() || event.collective().outcome() != v1::SATISFIED)
			return;
		const auto range = time_range(start(event));
		if (!range || range->earliest < stage.begin_ns() || range->latest >= stage.end_ns())
			return;
		if (event.collective().phase() == v1::DEVICE_READY)
			ready.emplace(key(event.id()), ordinal);
		if (event.collective().phase() == v1::DEVICE_COMPLETE)
			completed.emplace(key(event.id()), ordinal);
	}

	bool covers(const v1::Diagnosis& report, size_t stages) const {
		struct Span {
			size_t first = kMaxStages, last = 0;
			bool targets_request = false;
		};
		std::map<std::string_view, Span> gates;
		for (const auto& gate : report.aggregate_nodes())
			if (gate.complete())
				gates.try_emplace(gate.aggregate_id());
		for (const auto& edge : report.aggregate_edges()) {
			if (edge.grade() != v1::SEMANTIC || edge.relation() != v1::RELATION_COLLECTIVE_GATE)
				continue;
			const auto& p = edge.prerequisite();
			const auto& d = edge.dependent();
			if (p.has_event() && d.has_aggregate_id()) {
				auto gate = gates.find(d.aggregate_id());
				const auto at = ready.find(key(p.event()));
				if (gate != gates.end() && at != ready.end())
					gate->second.first = std::min(gate->second.first, at->second);
			} else if (p.has_aggregate_id() && d.has_event()) {
				auto gate = gates.find(p.aggregate_id());
				const auto at = completed.find(key(d.event()));
				if (gate != gates.end() && at != completed.end()) {
					gate->second.last = std::max(gate->second.last, at->second);
					gate->second.targets_request |= key(d.event()) == key(report.target());
				}
			}
		}
		// An input and output of the same gate can straddle several otherwise empty stages.
		std::vector<bool> cuts(stages - 1);
		bool target_proven = false;
		for (const auto& [_, span] : gates) {
			if (span.first >= span.last)
				continue;
			std::fill(cuts.begin() + span.first, cuts.begin() + span.last, true);
			target_proven |= span.targets_request;
		}
		return target_proven && std::find(cuts.begin(), cuts.end(), false) == cuts.end();
	}
};
}  // namespace

namespace {
std::optional<v1::WindowInput> read_stages(std::string_view tenant, const v1::DiagnosisRequest& request,
                                           uint64_t revision, int64_t cutoff, const SolveBudget& budget,
                                           const StageLoader& load, v1::StageRead* trace) {
	auto fail = [&](const char* reason) -> std::optional<v1::WindowInput> {
		if (trace)
			trace->set_fallback_reason(reason);
		return std::nullopt;
	};
	if (request.has_impact() || request.begin_ns() < 0 || request.end_ns() <= request.begin_ns() ||
	    request.end_ns() > cutoff || !valid(request.target()) || !revision || tenant.empty() ||
	    request.job_id().empty() || !load)
		return std::nullopt;
	const auto duration = request.end_ns() - request.begin_ns();
	if (duration > kStageNs * kMaxStages)
		return fail("stage_limit");
	if (duration <= kStageNs)
		return std::nullopt;

	v1::WindowInput merged;
	merged.set_tenant(std::string(tenant));
	merged.set_job_id(request.job_id());
	merged.set_revision(revision);
	merged.set_begin_ns(request.begin_ns());
	merged.set_end_ns(request.end_ns());
	*merged.mutable_target() = request.target();
	pin_solver_policy(merged, budget);
	const auto policy = merged.solver_policy().SerializeAsString();
	std::vector<v1::WindowInput> stages;
	size_t remaining_events = budget.max_events, remaining_bytes = budget.max_input_bytes;
	// Probe the target first, so non-collective requests need at most one extra read.
	for (auto end = request.end_ns(); end > request.begin_ns();) {
		if (budget.interrupted() || !remaining_events || !remaining_bytes)
			return fail(budget.interrupted() ? "interrupted" : "read_budget");
		const auto begin = std::max(request.begin_ns(), end - kStageNs);
		auto part = load(begin, end, remaining_events, remaining_bytes);
		const auto bytes = part.ByteSizeLong();
		const auto events = read_units(part);
		if (trace) {
			auto* slice = trace->add_slices();
			slice->set_begin_ns(begin);
			slice->set_end_ns(end);
			slice->set_events(events);
			slice->set_bytes(bytes);
			if (bytes <= remaining_bytes)
				slice->set_digest(sha256_hex(part.SerializeAsString()));
		}
		if (budget.interrupted())
			return fail("interrupted");
		if (part.truncated() || part.targeted_slice() || bytes > remaining_bytes || events > remaining_events)
			return fail("read_budget");
		if (part.tenant() != tenant || part.job_id() != request.job_id() || part.begin_ns() != begin ||
		    part.end_ns() != end || part.revision() != revision || part.input_cutoff_ns() < 0 ||
		    part.input_cutoff_ns() > cutoff ||
		    part.target().SerializeAsString() != request.target().SerializeAsString() ||
		    part.has_solver_policy() != part.has_manifest() ||
		    (part.has_manifest() && (part.manifest().cutoff_ns() != cutoff || !verify_manifest(part) ||
		                             part.solver_policy().SerializeAsString() != policy)))
			return fail("snapshot_conflict");
		if (!valid_events(part, stages.empty() ? std::optional{v1::DEVICE_COMPLETE} : std::nullopt))
			return fail(stages.empty() ? "target_unverified" : "invalid_stage_fact");
		remaining_events -= events;
		remaining_bytes -= bytes;
		merged.set_input_cutoff_ns(std::max(merged.input_cutoff_ns(), part.input_cutoff_ns()));
		stages.push_back(std::move(part));
		end = begin;
	}

	std::vector<const v1::WindowInput*> slices;
	std::map<EventKey, const v1::Event*> facts;
	Anchors anchors;
	for (auto it = stages.rbegin(); it != stages.rend(); ++it) {
		for (const auto& event : it->events()) {
			if (budget.interrupted())
				return fail("interrupted");
			const auto [prior, fresh] = facts.emplace(key(event.id()), &event);
			if (!fresh) {
				if (prior->second->SerializeAsString() != event.SerializeAsString())
					return fail("fact_conflict");
				continue;
			}
			anchors.record(*it, event, slices.size());
			*merged.add_events() = event;
		}
		slices.push_back(&*it);
	}
	if (anchors.ready.empty())
		return fail("missing_ready_anchor");
	if (!merge_context(merged, slices))
		return fail("context_conflict");
	if (budget.interrupted())
		return fail("interrupted");
	if (trace)
		*merged.mutable_stage_read() = *trace;
	seal_snapshot(merged, cutoff);
	if (merged.ByteSizeLong() > budget.max_input_bytes)
		return fail("merged_budget");
	const auto proof = solve(merged, budget);
	const auto& coverage = proof.coverage();
	if (budget.interrupted() || proof.truncated() || proof.ByteSizeLong() > budget.max_result_bytes ||
	    static_cast<size_t>(proof.aggregate_nodes_size()) > remaining_events)
		return fail(budget.interrupted() ? "interrupted" : "proof_budget");
	if (coverage.rejected_events() || coverage.conflicting_ids() || coverage.sources_with_gaps())
		return fail("incomplete_evidence");
	if (proof.aggregate_nodes().empty() ||
	    std::ranges::any_of(proof.aggregate_nodes(), [](const auto& gate) { return !gate.complete(); }))
		return fail("incomplete_membership");
	if (!anchors.covers(proof, stages.size()))
		return fail("unproven_boundary");
	return merged;
}

}  // namespace

std::optional<v1::WindowInput> load_collective_stages(std::string_view tenant, const v1::DiagnosisRequest& request,
                                                      uint64_t revision, int64_t cutoff, const SolveBudget& budget,
                                                      const StageLoader& load) {
	return read_stages(tenant, request, revision, cutoff, budget, load, nullptr);
}

LoadedWindow load_worker_window(std::string_view tenant, const v1::DiagnosisRequest& request, uint64_t revision,
                                int64_t cutoff, const SolveBudget& budget, const StageLoader& load) {
	auto events = budget.max_events;
	auto bytes = budget.max_input_bytes;
	bool attempted = false;
	auto read = [&](int64_t begin, int64_t end, size_t event_limit, size_t byte_limit) {
		auto part = load(begin, end, std::min(events, event_limit), std::min(bytes, byte_limit));
		attempted = true;
		events -= std::min(events, read_units(part));
		bytes -= std::min(bytes, part.ByteSizeLong());
		return part;
	};
	v1::StageRead trace;
	auto result = read_stages(tenant, request, revision, cutoff, budget, read, &trace);
	auto exhausted = [&] {
		LoadedWindow failure{WindowRead::exhausted, {}};
		*failure.input.mutable_stage_read() = std::move(trace);
		return failure;
	};
	if (budget.interrupted())
		return {WindowRead::interrupted, {}};
	if (result)
		return {WindowRead::staged, std::move(*result)};
	if (!events || !bytes)
		return exhausted();
	auto input = load(request.begin_ns(), request.end_ns(), events, bytes);
	if (budget.interrupted())
		return {WindowRead::interrupted, {}};
	if (attempted &&
	    (input.truncated() || input.targeted_slice() || read_units(input) > events || input.ByteSizeLong() > bytes))
		return exhausted();
	if (!trace.fallback_reason().empty()) {
		*input.mutable_stage_read() = trace;
		if (input.ByteSizeLong() > budget.max_input_bytes)
			return exhausted();
	}
	return {attempted ? WindowRead::fallback : WindowRead::direct, std::move(input)};
}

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
	current.set_begin_ns(preceding.begin_ns());
	if (!merge_context(current, {&preceding, &current}))
		return rejected("conflicting_stage_context");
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
