#include "causality/solved.h"

#include <algorithm>
#include <charconv>
#include <limits>
#include <tuple>

#include "analysis/probe_plan.h"
#include "causality/collective_graph.h"
#include "platform/digest.h"
#include "platform/hex.h"

namespace etrace::causality::detail {
namespace {

void append_branches(Solved& result, const Path& path, const SolveBudget& budget) {
	if (!path.duration || path.critical_parents.empty())
		return;
	auto& critical = *result.diagnosis.mutable_critical_path();
	struct Frame {
		size_t node;
		size_t next = 0;
	};
	std::vector<Frame> stack{{0}};
	size_t remaining = 8192;
	while (!stack.empty() && !budget.interrupted()) {
		auto& frame = stack.back();
		const auto& parents = path.critical_parents[frame.node];
		if (parents.empty()) {
			if (static_cast<size_t>(critical.branches_size()) >= budget.max_branches ||
			    stack.size() > remaining || budget.interrupted()) {
				critical.set_branches_truncated(true);
				return;
			}
			auto* branch = critical.add_branches();
			for (auto it = stack.rbegin(); it != stack.rend(); ++it) {
				if (result.diagnosis.aggregate_nodes_size())
					*branch->add_node_refs() = node_ref(result, it->node);
				if (it->node < result.events.size())
					*branch->add_nodes() = result.events[it->node]->id();
			}
			remaining -= stack.size();
		}
		if (frame.next == parents.size())
			stack.pop_back();
		else
			stack.push_back({parents[frame.next++]});
	}
}

struct Witness {
	EventKey next;
	v1::EvidenceGrade grade;
	std::string_view reason;
	size_t hops;
	std::string_view aggregate;
};

void rank_causes(Solved& result, const Window& window, const Path& path, bool complete, const SolveBudget& budget) {
	auto& out = result.diagnosis;
	if (!path.duration || out.truncated())
		return;
	std::map<EventKey, Witness> links;
	links.emplace(key(out.target()), Witness{{}, v1::SEMANTIC, {}, 0});
	auto connect = [&](const auto& graph, auto parents) {
		std::map<size_t, EventKey> outputs;
		for (size_t child = 0; child < result.events.size(); ++child) {
			const auto id = key(result.events[child]->id());
			for (const auto parent : parents(graph[child])) {
				if (parent >= result.events.size())
					outputs.try_emplace(parent, id);
				else
					links.try_emplace(key(result.events[parent]->id()),
					                  Witness{id, v1::SEMANTIC, {}, 0});
			}
		}
		for (const auto& [gate, child] : outputs) {
			const auto& aggregate = out.aggregate_nodes(gate - result.events.size()).aggregate_id();
			for (const auto parent : parents(graph[gate]))
				links.try_emplace(key(result.events[parent]->id()),
				                  Witness{child, v1::SEMANTIC, {}, 0, aggregate});
		}
	};
	connect(path.critical_parents, [](const auto& parents) -> const auto& { return parents; });
	if (out.aggregate_nodes_size())
		connect(result.graph, [](const auto& node) -> const auto& { return node.prerequisites; });
	for (const auto& edge : out.edges()) {
		if (edge.grade() == v1::SEMANTIC)
			links.try_emplace(key(edge.prerequisite()),
			                  Witness{key(edge.dependent()), v1::SEMANTIC, {}, 0});
	}
	for (auto grade : {v1::OBSERVED, v1::INFERRED}) {
		for (const auto& edge : out.edges()) {
			if (edge.grade() != grade)
				continue;
			auto child = links.find(key(edge.dependent()));
			if (child != links.end())
				links.try_emplace(key(edge.prerequisite()),
				                  Witness{child->first, grade, edge.reason(), child->second.hops + 1});
		}
	}
	struct Candidate {
		EventKey event;
		v1::EvidenceGrade grade;
		std::string_view reason;
		std::optional<uint64_t> duration;
		size_t hops;
	};
	std::vector<Candidate> candidates;
	for (const auto& root : out.root_candidates()) {
		const auto node = result.positions.at(key(root));
		candidates.push_back({key(root), v1::SEMANTIC, "critical_work_duration",
		                      complete ? result.graph[node].duration : std::nullopt, 0});
	}
	for (const auto& [id, witness] : links) {
		if (witness.grade != v1::SEMANTIC)
			candidates.push_back({id, witness.grade, witness.reason, {}, witness.hops});
	}
	std::ranges::sort(candidates, [](const auto& a, const auto& b) {
		if (a.grade != b.grade)
			return a.grade < b.grade;
		if (a.duration != b.duration)
			return a.duration > b.duration;
		return std::tie(a.hops, a.event) < std::tie(b.hops, b.event);
	});
	size_t remaining = 8192;
	for (const auto& candidate : candidates) {
		if (static_cast<size_t>(out.ranked_causes_size()) >= budget.max_ranked_causes || budget.interrupted())
			break;
		auto* ranked = out.add_ranked_causes();
		*ranked->mutable_event() = window.events.at(candidate.event)->id();
		ranked->set_grade(candidate.grade);
		ranked->set_reason(std::string(candidate.reason));
		if (candidate.duration)
			ranked->set_attributable_ns(*candidate.duration);
		auto id = candidate.event;
		while (id.second && remaining && !budget.interrupted()) {
			*ranked->add_path() = window.events.at(id)->id();
			--remaining;
			const auto& witness = links.at(id);
			if (out.aggregate_nodes_size()) {
				*ranked->add_path_refs()->mutable_event() = window.events.at(id)->id();
				if (!witness.aggregate.empty() && remaining) {
					ranked->add_path_refs()->set_aggregate_id(std::string(witness.aggregate));
					--remaining;
				}
			}
			id = witness.next;
		}
		if (id.second) {
			ranked->clear_path();
			ranked->clear_path_refs();
		}
	}
}

void attach_plans(Solved& result, const Window& window, const std::set<std::string>& reasons,
                  std::set<EventKey>& evidence, size_t plan_bytes) {
	auto& out = result.diagnosis;
	if (reasons.empty())
		return;
	std::set<std::string_view> hosts;
	for (const auto& id : evidence)
		hosts.insert(window.events.at(id)->host_id());
	using Scope = std::pair<std::string_view, std::string_view>;
	std::map<Scope, const v1::Event*> latest;
	for (const auto& [_, event] : window.events) {
		if (!event->has_capabilities() || !hosts.contains(event->host_id()) ||
		    window.gaps.contains(event->id().source_instance()))
			continue;
		auto [entry, inserted] = latest.emplace(Scope{event->host_id(), event->provider()}, event);
		if (!inserted && start(*event).has_normalized_ns() &&
		    (!start(*entry->second).has_normalized_ns() ||
		     start(*event).normalized_ns() > start(*entry->second).normalized_ns()))
			entry->second = event;
	}
	std::map<std::string_view, v1::ProbePlan> selected;
	for (const auto& [scope, event] : latest) {
		if (window.interrupted())
			return;
		const auto gaps = result.probe_gaps.find(event->host_id());
		const bool local = event->provider() == "etrace-linux";
		if (local && gaps == result.probe_gaps.end())
			continue;
		auto plan = plan_probes(*event, local ? gaps->second : reasons, 1000, 8, 30);
		if (plan.sources().empty())
			continue;
		auto& current = selected[scope.first];
		if (plan.covered_gaps_size() > current.covered_gaps_size() ||
		    (plan.covered_gaps_size() == current.covered_gaps_size() &&
		     plan.estimated_events_per_second() < current.estimated_events_per_second()))
			current = std::move(plan);
	}
	const auto& target = *window.events.at(key(out.target()));
	const auto& target_host = target.host_id();
	std::set<std::string_view> late, critical, controls;
	for (const auto& group : out.aggregate_nodes()) {
		if (!group.complete())
			continue;
		std::set<uint32_t> ranks(group.latest_ranks().begin(), group.latest_ranks().end());
		for (const auto& member : group.members())
			if (auto event = window.find_event(key(member.evidence())))
				(ranks.contains(member.rank()) ? late : controls).insert(event->host_id());
	}
	for (const auto& root : out.root_candidates())
		if (auto event = window.find_event(key(root)))
			critical.insert(event->host_id());
	bool control_selected = false;
	auto uncovered = reasons;
	std::vector<v1::ProbePlan*> eligible;
	const auto comparison = comparison_key(target);
	std::set<std::string_view> comparable;
	if (!comparison.empty() && comparable_workload(target))
		for (const auto& id : evidence) {
			const auto& candidate = *window.events.at(id);
			if (comparable_workload(candidate) && comparison_key(candidate) == comparison)
				comparable.insert(candidate.host_id());
		}
	for (auto& [host, plan] : selected) {
		if (host != target_host && (!comparison.empty() || plan.provider() == "etrace-linux") &&
		    !comparable.contains(host))
			continue;
		if (!target.workload_class().empty() && !plan.workload_class().empty() &&
		    plan.workload_class() != target.workload_class())
			continue;
		const auto& caps = window.events.at(key(plan.capability_evidence()))->capabilities();
		const auto& telemetry = caps.telemetry();
		const auto healthy = caps.has_telemetry() && telemetry.policy_state() == "BASELINE" &&
		                     telemetry.queue_saturation() < .6 && !telemetry.total_gaps() &&
		                     !telemetry.lost_records();
		if (late.contains(host))
			plan.set_host_role("late_member");
		else if (!control_selected && comparable.contains(host) && controls.contains(host) && healthy) {
			plan.set_host_role("healthy_control");
			control_selected = true;
		} else if (critical.contains(host) || host == target_host)
			plan.set_host_role("critical_resource");
		else
			plan.set_host_role("candidate");
		if (!target.workload_class().empty())
			plan.set_workload_class(target.workload_class());
		eligible.push_back(&plan);
	}
	const auto seed = window.probe_rotation_seed.empty() ? target.id().SerializeAsString()
	                                                     : std::string(window.probe_rotation_seed);
	prioritize_probe_hosts(eligible, seed, out.graph_revision());
	for (auto* candidate : eligible) {
		const auto required = candidate->ByteSizeLong() + comparison.size() + 96;
		if (static_cast<size_t>(out.probe_plans_size()) >= kMaxProbeHosts || required > plan_bytes) {
			mark_boundary(out, candidate->capability_evidence(), "probe_plan_budget_exhausted");
			break;
		}
		plan_bytes -= required;
		auto& plan = *candidate;
		const auto& host = plan.host();
		if (comparable_workload(target))
			plan.set_comparison(comparison);
		else
			plan.add_decision_reasons("missing_workload_cohort");
		if (auto finish = end(target); finish && finish->has_normalized_ns())
			plan.set_target_end_ns(finish->normalized_ns());
		else if (target.stamp().has_normalized_ns())
			plan.set_target_end_ns(target.stamp().normalized_ns());
		for (const auto& gap : plan.covered_gaps())
			uncovered.erase(gap);
		evidence.insert(key(plan.capability_evidence()));
		if (host == target_host || !out.has_suggested_probe_plan())
			*out.mutable_suggested_probe_plan() = plan;
		*out.add_probe_plans() = std::move(plan);
	}
	std::map<Scope, const v1::ProbePlan*> scheduled;
	for (const auto& plan : out.probe_plans())
		scheduled.emplace(Scope{plan.host(), plan.provider()}, &plan);
	for (const auto& [scope, event] : latest) {
		if (window.interrupted() || out.probe_recommendations_size() >= 64)
			return;
		if (scope.first != target_host && !comparable.contains(scope.first))
			continue;
		const auto planned = scheduled.find(scope);
		const auto local = result.probe_gaps.find(event->host_id());
		std::set<std::string> candidates;
		for (const auto& source : event->capabilities().sources())
			for (const auto& gap : source.resolves())
				if (gap.size() <= 128 && (reasons.contains(gap) || (local != result.probe_gaps.end() &&
				                                                    local->second.contains(gap))))
					candidates.insert(gap);
		for (const auto& gap : candidates) {
			auto options = probe_recommendations(gap, *event,
			                                     planned == scheduled.end() ? nullptr : planned->second);
			for (auto& option : options) {
				if (out.probe_recommendations_size() >= 64)
					return;
				evidence.insert(key(event->id()));
				uncovered.erase(gap);
				*out.add_probe_recommendations() = std::move(option);
			}
		}
	}
	for (const auto& gap : uncovered) {
		if (out.probe_recommendations_size() >= 64)
			break;
		auto suggestion = probe_recommendation(gap);
		suggestion.set_host(target_host);
		*out.add_probe_recommendations() = std::move(suggestion);
	}
}

void describe(v1::GraphNode& node, const v1::Event& event) {
	*node.mutable_event() = event.id();
	node.set_host(event.host_id());
	node.set_provider(event.provider());
	auto identity_hex = [](const std::string& bytes) {
		return hex_encode(std::span(reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size()));
	};
	if (event.trace_id().size() == 16 && event.trace_id().find_first_not_of('\0') != std::string::npos) {
		node.set_trace_id(identity_hex(event.trace_id()));
		if (event.span_id().size() == 8 && event.span_id().find_first_not_of('\0') != std::string::npos)
			node.set_span_id(identity_hex(event.span_id()));
	}
	if (event.has_observation())
		node.set_evidence_ref(event.observation().evidence_ref());
	if (event.has_actor())
		*node.mutable_actor() = event.actor();
	*node.mutable_resources() = event.resources();
	for (const auto& r : event.resources()) {
		if (r.kind() == "cpu") {
			const auto& id = r.opaque_id();
			uint32_t cpu;
			const auto [end, status] = std::from_chars(id.data(), id.data() + id.size(), cpu);
			if (status == std::errc{} && end == id.data() + id.size())
				node.set_cpu(cpu);
		}
	}
	if (event.has_execution()) {
		node.set_operation(v1::WorkKind_Name(event.execution().kind()));
	} else if (event.has_wait()) {
		node.set_operation(v1::Outcome_Name(event.wait().outcome()));
	} else if (event.has_activity() && event.activity().activity_kind().size() <= 128) {
		node.set_operation(event.activity().activity_kind());
	} else if (event.has_collective()) {
		node.set_rank(event.collective().rank());
		node.set_operation(v1::Phase_Name(event.collective().phase()));
	} else if (event.has_workload_phase()) {
		const auto& phase = event.workload_phase();
		node.set_operation(phase.phase());
		v1::WorkloadPhase stage;
		stage.set_attempt(phase.attempt());
		stage.set_microbatch(phase.microbatch());
		stage.set_pipeline_stage(phase.pipeline_stage());
		stage.set_batch_generation(phase.batch_generation());
		stage.set_branch(phase.branch());
		stage.set_unit_key(phase.unit_key());
		stage.set_batch_id(phase.batch_id());
		stage.set_operation_id(phase.operation_id());
		if (phase.has_global_step())
			stage.set_global_step(phase.global_step());
		node.set_stage_key(sha256_hex(workload_shape(phase) + stage.SerializeAsString()).substr(0, 24));
		if (event.workload_phase().has_rank())
			node.set_rank(event.workload_phase().rank());
	} else if (event.has_transition()) {
		if (event.transition().reason().size() <= 128)
			node.set_operation(event.transition().reason());
		if (event.transition().has_cpu())
			node.set_cpu(event.transition().cpu());
	}
	*node.mutable_begin() = start(event);
	if (auto finish = end(event))
		*node.mutable_end() = *finish;
	if (event.has_observation()) {
		node.set_kind(v1::ObservedInterval::Kind_Name(event.observation().kind()));
	} else {
		const auto* field = event.GetDescriptor()->FindFieldByNumber(event.payload_case());
		node.set_kind(std::string(field->name()));
	}
}

// Count encoded proof fields including their protobuf tags and lengths. The event catalog and
// operational metadata are covered by the independent total result limit.
size_t proof_bytes(const v1::Diagnosis& out) {
	size_t total = 0;
	auto add = [&](int field, const auto& messages) {
		for (const auto& message : messages)
			total += witness_size(field, message);
	};
	using D = v1::Diagnosis;
	add(D::kEdgesFieldNumber, out.edges());
	add(D::kAggregateEdgesFieldNumber, out.aggregate_edges());
	add(D::kAggregateNodesFieldNumber, out.aggregate_nodes());
	// Only a contradiction with event witnesses is proof. Generic recovery hints are result metadata.
	for (const auto& gap : out.evidence_gaps())
		if (gap.code() == kEarlyProxy)
			total += witness_size(D::kEvidenceGapsFieldNumber, gap);
	add(D::kCollectivesFieldNumber, out.collectives());
	add(D::kWaitCyclesFieldNumber, out.wait_cycles());
	add(D::kClaimsFieldNumber, out.claims());
	add(D::kCoverageAssessmentsFieldNumber, out.coverage_assessments());
	add(D::kRootCandidatesFieldNumber, out.root_candidates());
	add(D::kRankedCausesFieldNumber, out.ranked_causes());
	add(v1::ImpactSummary::kTargetsFieldNumber, out.impact_summary().targets());
	if (out.has_critical_path())
		total += witness_size(D::kCriticalPathFieldNumber, out.critical_path());
	return total;
}

}  // namespace

void bound_report(v1::Diagnosis& out, const Window& window, const SolveBudget& budget, const v1::ImpactFilter* impact) {
	const auto limit = budget.max_result_bytes;
	const auto allowance = budget.witness_limit();
	auto reason = window.limit_reason();
	out.set_candidate_scans(window.candidate_scans());
	if (reason.empty() && !window.interrupted()) {
		out.set_witness_bytes(proof_bytes(out));
		if (out.witness_bytes() > allowance)
			reason = "witness_byte_budget_exhausted";
		else if (out.ByteSizeLong() > limit)
			reason = "result_byte_budget_exhausted";
		else if (!window.interrupted())
			return;
	}
	v1::Diagnosis partial;
	partial.set_status("PARTIAL");
	partial.set_metric_semantics_version(out.metric_semantics_version());
	partial.set_tenant(out.tenant());
	partial.set_job_id(out.job_id());
	partial.set_clock_quality(out.clock_quality());
	partial.set_graph_revision(out.graph_revision());
	partial.set_candidate_scans(window.candidate_scans());
	partial.set_witness_bytes(0);
	*partial.mutable_target() = out.target();
	*partial.mutable_coverage() = out.coverage();
	if (impact)
		*partial.mutable_impact_summary()->mutable_filter() = *impact;
	if (window.interrupted()) {
		interrupt_report(partial, budget);
		out.Swap(&partial);
		return;
	}
	partial.add_unknown_reasons(std::string(reason));
	mark_boundary(partial, out.target(), reason);
	if (partial.ByteSizeLong() > limit) {
		partial.clear_coverage();
		partial.clear_impact_summary();
		partial.clear_boundaries();
		partial.clear_clock_quality();
		if (partial.ByteSizeLong() > limit) {
			partial.clear_tenant();
			partial.clear_job_id();
			partial.clear_target();
		}
		if (partial.ByteSizeLong() > limit) {
			partial.Clear();
			partial.set_status("PARTIAL");
			partial.set_truncated(true);
			if (partial.ByteSizeLong() > limit)
				partial.clear_status();
			if (partial.ByteSizeLong() > limit)
				partial.Clear();
		}
	}
	std::set<EventKey> included;
	// Reserve the largest possible varint growth for the byte counter.
	size_t bytes = partial.ByteSizeLong() + 9;
	auto include = [&](const v1::EventId& id) {
		if (included.contains(key(id)))
			return true;
		const auto* event = window.find_event(key(id));
		if (!event)
			return false;
		v1::GraphNode node;
		describe(node, *event);
		const auto size = witness_size(v1::Diagnosis::kNodesFieldNumber, node) +
		                  witness_size(v1::Diagnosis::kEvidenceRefsFieldNumber, id);
		if (bytes > limit || size > limit - bytes)
			return false;
		bytes += size;
		*partial.add_nodes() = std::move(node);
		*partial.add_evidence_refs() = id;
		included.insert(key(id));
		return true;
	};
	if (!impact && include(out.target())) {
		for (const auto& edge : out.edges()) {
			if (window.interrupted())
				break;
			auto retained = edge;
			if (retained.grade() == v1::SEMANTIC) {
				retained.set_grade(v1::OBSERVED);
				retained.set_reason(std::string(reason));
				retained.clear_separation();
			}
			const auto size = witness_size(v1::Diagnosis::kEdgesFieldNumber, retained);
			if (size > allowance - partial.witness_bytes() ||
			    !std::ranges::all_of(retained.evidence_refs(), include) || size > limit - bytes)
				break;
			*partial.add_edges() = std::move(retained);
			bytes += size;
			partial.set_witness_bytes(partial.witness_bytes() + size);
		}
	}
	if (window.interrupted())
		interrupt_report(partial, budget);
	out.Swap(&partial);
}

void interrupt_report(v1::Diagnosis& out, const SolveBudget& budget) {
	const bool cancelled = budget.stop.stop_requested();
	const char* reason = cancelled ? "cancelled" : "deadline_exceeded";
	out.set_status(cancelled ? "CANCELLED" : "PARTIAL");
	mark_boundary(out, out.target(), reason);
	out.add_unknown_reasons(reason);
	out.clear_critical_path();
	out.clear_root_candidates();
	out.clear_ranked_causes();
	out.clear_reference_baseline_ns();
	out.clear_reference_model();
	out.clear_critical_path_delay_ns();
	out.clear_amplification();
	out.clear_peer_gpu_impact_ns();
	out.clear_peer_gpu_impact_upper_ns();
	out.clear_peer_partition_impact_ns();
	out.clear_peer_partition_impact_upper_ns();
	out.clear_claims();
	out.clear_coverage_assessments();
	out.clear_thread_blocked_ns();
	out.clear_probe_plans();
	out.clear_probe_recommendations();
	out.clear_suggested_probe_plan();
	for (auto& node : *out.mutable_nodes())
		node.clear_slack_ns();
}

void finish_report(Solved& result, const Window& window, const Path& path, std::set<EventKey>& evidence,
                   const std::set<std::string>& reasons, const SolveBudget& budget) {
	auto& out = result.diagnosis;
	attach_plans(result, window, reasons, evidence, budget.max_result_bytes / 2);
	const bool complete = reasons.empty() && !out.truncated();
	if (!out.truncated()) {
		append_branches(result, path, budget);
		rank_causes(result, window, path, complete, budget);
	} else {
		out.clear_root_candidates();
		out.mutable_critical_path()->mutable_duration()->clear_upper_ns();
	}
	for (const auto& id : evidence) {
		if (budget.interrupted()) {
			interrupt_report(out, budget);
			return;
		}
		const auto& event = *window.events.at(id);
		*out.add_evidence_refs() = event.id();
		auto& node = *out.add_nodes();
		describe(node, event);
		const auto position = result.positions.find(id);
		if (complete && position != result.positions.end() && position->second < path.slack_ns.size())
			node.set_slack_ns(path.slack_ns[position->second]);
	}
	for (const auto& reason : reasons)
		out.add_unknown_reasons(reason);
	if (complete) {
		for (int i = 0; i < out.aggregate_nodes_size(); ++i) {
			const auto index = result.events.size() + i;
			if (index < path.slack_ns.size())
				out.mutable_aggregate_nodes(i)->set_slack_ns(path.slack_ns[index]);
		}
		out.set_status("COMPLETE");
		if (budget.reference_baseline_ns && !budget.reference_model.empty() &&
		    budget.reference_model.size() <= 128 && path.duration &&
		    *path.duration >= *budget.reference_baseline_ns) {
			const auto delay = *path.duration - *budget.reference_baseline_ns;
			out.set_critical_path_delay_ns(delay);
			out.set_reference_baseline_ns(*budget.reference_baseline_ns);
			out.set_reference_model(budget.reference_model);
			if (delay && out.has_peer_gpu_impact_ns() && out.root_candidates_size() == 1)
				out.set_amplification(static_cast<double>(out.peer_gpu_impact_ns()) /
				                      static_cast<double>(delay));
		}
	}
	if (budget.interrupted())
		interrupt_report(out, budget);
}

}  // namespace etrace::causality::detail
