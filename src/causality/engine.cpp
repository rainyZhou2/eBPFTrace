#include "causality/engine.h"

#include <algorithm>
#include <map>
#include <ranges>
#include <set>

#include "analysis/critical_path.h"
#include "analysis/stall.h"
#include "analysis/workload.h"
#include "causality/collective_graph.h"
#include "causality/discovery.h"
#include "causality/impact.h"
#include "causality/interval_bounds.h"
#include "causality/partition/execution.h"
#include "causality/resource_graph.h"
#include "causality/rules.h"
#include "causality/solved.h"
#include "causality/window.h"
#include "causality/workload_graph.h"

namespace etrace::causality {
namespace {

std::string_view release_gap(const v1::Event& e) {
	const auto& source = e.id().source_instance();
	std::string_view family;
	if (source == "pthread_lock" || source.ends_with("-pthread_lock"))
		family = "missing_mutex_release";
	else if (source == "pthread_rwlock" || source.ends_with("-pthread_rwlock"))
		family = "missing_rwlock_release";
	else if (source == "pthread_spin" || source.ends_with("-pthread_spin"))
		family = "missing_spin_release";
	for (const auto& r : e.resources()) {
		if (r.kind() != "lock_mode")
			continue;
		const auto& mode = r.opaque_id();
		const std::string_view gap = mode == "spin"                      ? "missing_spin_release"
		                             : mode == "read" || mode == "write" ? "missing_rwlock_release"
		                             : mode == "mutex"                   ? "missing_mutex_release"
		                                                                 : "";
		if (gap.empty() || (!family.empty() && gap != family))
			return {};
		family = gap;
	}
	return family;
}

bool complete_wait(const v1::WaitCondition& wait, const std::set<ResourceKey>& proven) {
	if (wait.outcome() != v1::SATISFIED || !wait.has_end()) {
		return false;
	}
	std::set<ResourceKey> required;
	for (const auto& resource : wait.prerequisites()) {
		if (!stable(resource) || !required.insert(key(resource)).second) {
			return false;
		}
	}
	if (required.empty() || !std::ranges::includes(required, proven)) {
		return false;
	}
	switch (wait.mode()) {
		case v1::ALL:
			return required == proven;
		case v1::ANY:
			return proven.size() == 1;
		case v1::QUORUM:
			return wait.has_quorum() && wait.quorum() > 0 && wait.quorum() <= required.size() &&
			       wait.quorum() == proven.size();
		default:
			return false;
	}
}

std::optional<uint64_t> duration(const v1::Event& event, std::set<std::string>& reasons) {
	if (event.activity().activity_kind() == "cuda_sync") {
		reasons.insert("unverified_device_prefix");
		return {};
	}
	if (event.activity().activity_kind().ends_with("_error")) {
		reasons.insert("failed_device_operation");
		return {};
	}
	if (event.has_workload_phase() || event.has_topology_binding())
		return 0;
	if (event.has_batch_membership() || event.has_observation() || event.has_capabilities() ||
	    event.has_coverage_manifest() || event.has_group_membership() || event.has_device_stall()) {
		return {};
	}
	if (event.has_storage_io() && !event.storage_io().has_end())
		return 0;
	if (const auto* finish = end(event)) {
		auto raw_length = elapsed(start(event), *finish);
		if (!raw_length || (event.has_execution() &&
		                    (event.execution().kind() == v1::WORK_KIND_UNSPECIFIED ||
		                     !v1::WorkKind_IsValid(event.execution().kind()) ||
		                     (event.execution().kind() == v1::TARGET_BOUNDARY && *raw_length != 0)))) {
			return {};
		}
		auto a = time_range(start(event));
		auto b = time_range(*finish);
		if (!a || !b) {
			reasons.insert("unbounded_clock_duration");
			return 0;
		}
		if (a->earliest > b->latest) {
			reasons.insert("clock_order_conflict");
			return {};
		}
		if (event.has_wait() || event.activity().activity_kind() == "cuda_api" ||
		    event.activity().activity_kind() == "cuda_nccl_kernel") {
			return 0;
		}
		if (a->earliest != a->latest || b->earliest != b->latest) {
			reasons.insert("uncertain_clock_duration");
		}
		return b->earliest > a->latest ? distance(a->latest, b->earliest) : 0;
	}
	if (event.has_wait() || event.has_activity() || event.has_execution() || event.has_gap()) {
		return {};
	}
	return 0;
}

bool complete_predecessors(const v1::Event& event) {
	if (event.has_execution()) {
		return event.execution().predecessors_complete();
	}
	if (event.has_activity()) {
		return event.activity().predecessors_complete();
	}
	return event.has_workload_phase() || event.has_topology_binding() || event.has_transfer_segment() ||
	       event.has_storage_io() || event.has_wait() || event.point_predecessors_complete();
}

void quarantine(v1::DependencyEdge& edge, const char* reason) {
	edge.set_grade(v1::CONFLICT);
	edge.set_reason(reason);
	edge.clear_separation();
}

bool bounded_scope(const v1::WindowInput& input, const v1::ImpactFilter* impact) {
	return !input.tenant().empty() && input.tenant().size() <= 256 && !input.job_id().empty() &&
	       input.job_id().size() <= 256 && input.begin_ns() < input.end_ns() && input.revision() > 0 &&
	       (impact ? stable(impact->resource()) && impact->input_cutoff_ns() >= input.end_ns()
	               : valid(input.target()));
}

}  // namespace

namespace detail {

static NodeBindings resolve(const Window& window, const DependencyIndex& index, const v1::Event& event,
                            size_t remaining, v1::Diagnosis& out, bool gated) {
	NodeBindings resolved;
	auto& reasons = resolved.reasons;
	std::vector<const v1::Dependency*> bindings;
	for (const auto& binding : event.dependencies()) {
		bindings.push_back(&binding);
	}
	const auto discovered = index.discover(event, reasons);
	if (window.stopped())
		return resolved;
	std::set<const v1::Dependency*> indexed;
	for (const auto& binding : discovered) {
		if (gated && binding.relation() == v1::COLLECTIVE_PHASE &&
		    window.events.at(key(binding.prerequisite()))->collective().phase() == v1::DEVICE_READY &&
		    binding.resource().kind() == "collective_group")
			continue;
		indexed.insert(&binding);
		bindings.push_back(&binding);
	}
	std::ranges::sort(bindings, [](const auto* a, const auto* b) {
		auto order = [](const auto* d) {
			const bool context =
			        d->relation() == v1::OBSERVED_ASSOCIATION || d->relation() == v1::INFERRED_ASSOCIATION;
			return std::tuple(context, key(d->prerequisite()), d->relation(), key(d->resource()));
		};
		return order(a) < order(b);
	});
	std::set<ResourceKey> proven;

	for (const auto* binding : bindings) {
		if (resolved.edges.size() >= remaining) {
			mark_boundary(out, binding->prerequisite(), "edge_budget_exhausted");
			break;
		}
		const bool generated = indexed.contains(binding);
		if (window.stopped() || (!generated && !window.scan_candidates()))
			break;
		auto edge = evaluate(window, event, *binding);
		if (window.stopped())
			break;
		if (edge.grade() == v1::SEMANTIC && window.incomplete_candidates && generated) {
			edge.set_grade(v1::OBSERVED);
			edge.set_reason("incomplete_candidate_index");
		}
		if (out.truncated() && edge.reason() == "missing_prerequisite")
			mark_boundary(out, binding->prerequisite(), "missing_prerequisite");
		if (edge.grade() == v1::SEMANTIC && event.has_wait() &&
		    !proven.insert(key(binding->resource())).second) {
			quarantine(edge, "ambiguous_wait_binding");
		}
		resolved.edges.push_back(std::move(edge));
	}
	bool wait_complete =
	        !event.has_wait() || (resolved.edges.size() == bindings.size() && complete_wait(event.wait(), proven));
	if (event.has_wait()) {
		for (const auto& edge : resolved.edges) {
			wait_complete &= edge.grade() == v1::SEMANTIC;
		}
		if (!wait_complete) {
			reasons.insert("incomplete_wait_predicate");
		}
	}
	for (auto& edge : resolved.edges) {
		if (edge.grade() != v1::SEMANTIC) {
			reasons.insert(edge.reason());
			continue;
		}
		if (!wait_complete) {
			edge.set_grade(v1::OBSERVED);
			edge.set_reason("incomplete_wait_predicate");
		}
	}
	return resolved;
}

static void build_graph(Solved& result, const Window& window, const v1::WindowInput& input, const SolveBudget& budget,
                        GraphCache* cache, const v1::ImpactFilter* impact, partition::Trial* trial) {
	auto& out = result.diagnosis;
	if (budget.interrupted()) {
		interrupt_report(out, budget);
		return;
	}
	std::set<std::string> reasons;
	if (out.coverage().conflicting_ids()) {
		reasons.insert("conflicting_event_ids");
	}
	if (out.coverage().sources_with_gaps()) {
		reasons.insert("coverage_gap");
	}
	if (out.coverage().rejected_events()) {
		reasons.insert("rejected_events");
	}
	auto target = window.events.find(key(input.target()));
	if (!impact && target == window.events.end()) {
		out.add_unknown_reasons("target_not_observed");
		if (out.truncated()) {
			out.add_unknown_reasons("budget_exhausted");
		}
		for (const auto& reason : reasons) {
			out.add_unknown_reasons(reason);
		}
		return;
	}

	if (cache && !cache->prepare(input, window, budget))
		cache = nullptr;
	const DependencyIndex index(window);
	WorkloadIndex workloads(window);
	auto& queue = result.events;
	std::set<const v1::Event*> reached;
	std::set<EventKey> evidence;
	auto enqueue = [&](const v1::Event* e) {
		result.positions.emplace(key(e->id()), queue.size());
		queue.push_back(e);
		reached.insert(e);
		evidence.insert(key(e->id()));
	};
	if (impact) {
		*out.mutable_impact_summary()->mutable_filter() = *impact;
		for (const auto& [_, event] : window.events) {
			if (!window.scan_candidates())
				return;
			if (impact_target(*event) || event->has_topology_binding() ||
			    has_resource(*event, impact->resource()))
				enqueue(event);
		}
	} else {
		enqueue(target->second);
	}
	result.graph.resize(queue.size());
	CollectiveGraph aggregates(window, budget, result, reached, evidence, reasons);
	size_t normalized = 0;
	for (size_t i = 0; i < queue.size(); ++i) {
		const auto& event = *queue[i];
		if (budget.interrupted()) {
			interrupt_report(out, budget);
			return;
		}
		normalized += time_range(start(event)).has_value() && (!end(event) || time_range(*end(event)));
		auto length = duration(event, reasons);
		auto begin_time = time_range(start(event));
		auto end_time = end(event) ? time_range(*end(event)) : begin_time;
		if (!begin_time || !end_time || begin_time->earliest < input.begin_ns() ||
		    begin_time->latest >= input.end_ns() || end_time->latest > input.end_ns()) {
			reasons.insert("unverified_window_membership");
			length = {};
		}
		result.graph[i].duration = length;
		auto& gaps = result.probe_gaps[event.host_id()];
		if (!length || !complete_predecessors(event)) {
			reasons.insert("incomplete_execution_model");
		}
		if (event.has_replay_resource() && !window.lifecycle_allows(event, event.replay_resource().pool())) {
			reasons.insert("unverified_resource_lifetime");
		}
		if (event.has_wait() || event.activity().activity_kind() == "cuda_api" ||
		    event.activity().activity_kind() == "cuda_nccl_kernel" ||
		    (!event.has_execution() && !event.has_activity()) ||
		    (event.has_execution() && event.execution().kind() == v1::TARGET_BOUNDARY && i != 0)) {
			result.replayable = false;
		}
		if (!length || !complete_predecessors(event) || (event.has_wait() && !event.wait().has_replay_gate()) ||
		    event.has_observation() || event.has_capabilities() || event.has_gap() ||
		    event.has_device_stall() || event.has_lifecycle() ||
		    (event.has_execution() && event.execution().kind() == v1::TARGET_BOUNDARY && i != 0)) {
			result.calibrated_dag_replayable = false;
		}
		const auto completion = aggregates.discover(i);
		if (window.stopped())
			return;
		// A contradicted completion cannot fall back to a cached, explicit or rank-local phase edge.
		if (completion == CollectiveGraph::Completion::rejected)
			continue;
		const bool gated = completion == CollectiveGraph::Completion::linked;
		const auto remaining = aggregates.remaining_edges();
		const auto* cached = cache && !event.has_workload_phase() && event.collective().bridge_id().empty()
		                             ? cache->lookup(event)
		                             : nullptr;
		NodeBindings fresh;
		if (!cached || cached->edges.size() > remaining || cached->candidate_scans > window.scans_left()) {
			const auto before = window.candidate_scans();
			fresh = event.has_workload_phase() ? workloads.resolve(event, remaining)
			                                   : resolve(window, index, event, remaining, out, gated);
			fresh.candidate_scans = window.candidate_scans() - before;
			if (cache && !event.has_workload_phase() && event.collective().bridge_id().empty() &&
			    !out.truncated() && !window.stopped())
				cache->remember(event, fresh, budget.max_result_bytes);
			cached = &fresh;
		} else if (!window.scan_candidates(cached->candidate_scans)) {
			return;
		}
		reasons.insert(cached->reasons.begin(), cached->reasons.end());
		for (const auto& reason : cached->reasons) {
			if (reason != "incomplete_wait_predicate" && reason != "unsupported_dependency_binding")
				gaps.insert(reason);
		}
		if (event.activity().activity_kind() == "cuda_sync") {
			gaps.insert("missing_nvidia_rm_ioctl");
			gaps.insert("missing_gpu_uvm_fault");
		}
		if (event.wait().completion_relation() == v1::RDMA_COMPLETION &&
		    cached->reasons.contains("incomplete_wait_predicate")) {
			gaps.insert("missing_rdma_verbs");
		}
		if (event.provider() == "etrace-linux") {
			auto has = [&](std::string_view kind) {
				return std::ranges::any_of(event.resources(), [&](const auto& r) {
					return r.kind() == kind && r.scope() == event.host_id() &&
					       !r.opaque_id().empty();
				});
			};
			auto has_value = [&](std::string_view kind, std::string_view val) {
				return std::ranges::any_of(event.resources(), [&](const auto& r) {
					return r.kind() == kind && r.scope() == event.host_id() && r.opaque_id() == val;
				});
			};
			if (has("page_fault")) {
				if (has_value("fault_result", "major"))
					gaps.insert("missing_page_cache_wait");
				else if (has_value("fault_result", "retry"))
					gaps.insert("missing_kernel_lock_contention");
			}
			if (has("gpu_uvm_ioctl") && has("gpu_uvm_domain") && cached->edges.empty()) {
				gaps.insert("missing_gpu_uvm_fault");
			}
			auto record = [&](std::string_view gap) {
				gaps.emplace(gap);
				reasons.emplace(gap);
			};
			if (event.execution().kind() == v1::CPU_RUNNABLE) {
				if (!has("cpu"))
					record("missing_runqueue_placement");
				// A kernel with per-task throttling reports whether the task
				// was in throttle limbo; outside it, quota cannot explain
				// the wait and enabling quota probes would not resolve it.
				const bool outside_limbo = std::ranges::any_of(event.resources(), [&](const auto& r) {
					return r.kind() == "throttle_limbo" && r.opaque_id() == "no" &&
					       r.scope() == event.host_id();
				});
				if (has("cgroup_cpu") && !has("cfs_rq_throttle") && !outside_limbo)
					gaps.insert("missing_runqueue_quota");
			}
			if (event.wait().completion_relation() == v1::SCHED_WAKE)
				gaps.insert("missing_wait_syscall");
			const bool unbound = event.wait().completion_relation() == v1::LOCK_RELEASE &&
			                     cached->reasons.contains("incomplete_wait_predicate");
			if (unbound || cached->reasons.contains("missing_lock_release") ||
			    (event.synchronization().action() == v1::Synchronization::ACQUIRE &&
			     std::ranges::any_of(event.resources(),
			                         [](const auto& r) { return r.kind() == "lock" && r.partial(); }))) {
				if (unbound)
					record("missing_lock_release");
				if (auto gap = release_gap(event); !gap.empty())
					record(gap);
			}
		}
		std::set<size_t> unique_parents;
		for (const auto& resolved : cached->edges) {
			if (window.interrupted() ||
			    (!impact && !window.admit_witness(v1::Diagnosis::kEdgesFieldNumber, resolved)))
				return;
			auto& edge = *out.add_edges();
			edge = resolved;
			for (const auto& id : edge.evidence_refs())
				evidence.insert(key(window.events.at(key(id))->id()));
			if (edge.grade() != v1::SEMANTIC)
				continue;
			const auto id = key(edge.prerequisite());
			const auto* observation = window.events.at(id);
			auto [parent, inserted] = result.positions.emplace(key(observation->id()), queue.size());
			if (inserted) {
				reached.insert(observation);
				queue.push_back(observation);
				result.graph.emplace_back();
			}
			unique_parents.insert(parent->second);
		}
		if (window.stopped())
			return;
		result.graph[i].prerequisites.assign(unique_parents.begin(), unique_parents.end());
	}

	aggregates.link();
	if (impact) {
		finish_impact(result, window, *impact, reasons, budget);
		return;
	}
	index.append_peer_context(out, evidence, budget.max_edges - out.aggregate_edges_size());
	if (window.stopped())
		return;
	if (reasons.contains("discovery_budget_exhausted") || reasons.contains("cuda_gate_budget_exhausted")) {
		mark_boundary(out, input.target(), "discovery_budget_exhausted");
	}
	window.collectives.report(out, reached, window.events, budget.max_edges);
	aggregates.annotate();
	for (const auto& collective : out.collectives()) {
		reasons.insert(collective.reason_codes().begin(), collective.reason_codes().end());
		if (collective.descriptor_conflict()) {
			reasons.insert("collective_descriptor_conflict");
		}
		if (collective.incomplete() || !collective.missing_ranks().empty()) {
			reasons.insert("incomplete_collective");
		}
	}

	out.set_clock_quality(normalized == queue.size() ? "calibrated" : normalized ? "mixed" : "protocol_only");

	ResourceGraph rg;
	rg.build(window, aggregates.remaining_edges(), &reached);
	if (window.stopped())
		return;
	if (rg.truncated())
		mark_boundary(out, input.target(), "resource_graph_budget_exhausted");
	for (const auto& cycle : rg.detect_cycles(trial ? trial->shards : 0)) {
		if (out.wait_cycles_size() >= 64) {
			mark_boundary(out, input.target(), "wait_cycle_budget_exhausted");
			break;
		}
		auto* detail = out.add_wait_cycles();
		detail->set_reason(cycle.reason);
		for (const auto& id : cycle.evidence) {
			*detail->add_evidence_refs() = window.events.at(id)->id();
			evidence.insert(id);
		}
		if (!window.admit_witness(v1::Diagnosis::kWaitCyclesFieldNumber, *detail))
			return;
		reasons.insert(cycle.confirmed ? "confirmed_wait_for_cycle" : "candidate_wait_for_cycle");
	}
	if (budget.interrupted()) {
		interrupt_report(out, budget);
		return;
	}
	if (out.truncated()) {
		reasons.insert("budget_exhausted");
	}
	Path path;
	if (trial) {
		std::vector<size_t> owners(result.graph.size());
		std::map<std::string_view, size_t> sources;
		for (size_t i = 0; i < queue.size(); ++i) {
			const auto it = sources.try_emplace(queue[i]->id().source_instance(), sources.size()).first;
			owners[i] = it->second % trial->shards;
		}
		for (size_t i = queue.size(); i < owners.size(); ++i)
			owners[i] = i % trial->shards;
		path = trial->dispatch ? trial->dispatch(result.graph, 0, owners, budget, *trial)
		                       : partition::execute(result.graph, 0, owners, budget, *trial);
		if (trial->status != partition::Status::ok)
			return;
	} else {
		path = cache ? cache->paths.refresh(result.graph, 0) : critical_path(result.graph, 0);
	}
	if (!path.cyclic_or_downstream.empty()) {
		reasons.insert("causal_cycle");
		for (auto& edge : *out.mutable_aggregate_edges())
			edge.set_grade(v1::CONFLICT);
		for (auto& edge : *out.mutable_edges()) {
			if (edge.grade() == v1::SEMANTIC &&
			    path.cyclic_or_downstream.contains(result.positions.at(key(edge.prerequisite()))) &&
			    path.cyclic_or_downstream.contains(result.positions.at(key(edge.dependent())))) {
				quarantine(edge, "causal_cycle_or_downstream");
			}
		}
		for (auto& collective : *out.mutable_collectives()) {
			collective.clear_propagation();
		}
	} else if (!path.duration) {
		reasons.insert("duration_overflow");
	} else {
		auto& critical = *out.mutable_critical_path();
		critical.mutable_duration()->set_lower_ns(*path.duration);
		if (reasons.empty()) {
			critical.mutable_duration()->set_upper_ns(*path.duration);
		} else if (reasons.size() == 1 && reasons.contains("uncertain_clock_duration")) {
			std::vector<IntervalDagNode> bounds;
			for (size_t i = 0; i < result.graph.size(); ++i) {
				auto node = i < queue.size() ? event_duration_bounds(*queue[i]) : BoundedDuration{0, 0};
				bounds.push_back({node, result.graph[i].prerequisites, {}});
			}
			if (const auto bound = propagate_dag_bounds(bounds, 0); bound.upper_ns) {
				critical.mutable_duration()->set_upper_ns(*bound.upper_ns);
			}
		}
		std::ranges::sort(path.critical, [&](auto a, auto b) {
			if (a >= queue.size() || b >= queue.size())
				return a < b;
			return key(queue[a]->id()) < key(queue[b]->id());
		});
		for (auto node : path.critical) {
			if (out.aggregate_nodes_size())
				*critical.add_critical_node_refs() = node_ref(result, node);
			if (node >= queue.size())
				continue;
			*critical.add_critical_nodes() = queue[node]->id();
			const auto& event = *queue[node];
			// The two monotonic stamps can prove local queuing even when the
			// cross-host duration lower bound rounds down to zero.
			const bool local_queue =
			        *path.duration == 0 && result.graph[node].duration &&
			        event.execution().kind() == v1::CPU_RUNNABLE && start(event).domain() == "monotonic" &&
			        elapsed(start(event), event.execution().end()).value_or(0) > 0 &&
			        !window.gaps.contains(event.id().source_instance()) &&
			        std::ranges::any_of(result.graph[node].prerequisites, [&](size_t parent) {
				        return parent < queue.size() &&
				               queue[parent]->wait().completion_relation() == v1::SCHED_WAKE;
			        });
			if (path.first_work.contains(node) || local_queue) {
				*out.add_root_candidates() = event.id();
			}
			if (local_queue)
				reasons.insert("unquantified_local_queue");
		}
	}
	const bool completion_depends_on_group = std::ranges::any_of(
	        queue, [](const auto* e) { return e->collective().phase() == v1::DEVICE_COMPLETE; });
	if (reasons.contains("missing_prerequisite") ||
	    (completion_depends_on_group && reasons.contains("incomplete_collective")) ||
	    reasons.contains("collective_descriptor_conflict") || reasons.contains("clock_order_conflict") ||
	    reasons.contains("unverified_collective_winners"))
		out.clear_root_candidates();
	if (target->second->has_workload_phase()) {
		measure_workload(out, *target->second, window.events, evidence);
	}
	if (!out.truncated())
		measure_stalls(out, input, window, evidence, budget);
	if (reasons.contains("clock_order_conflict") && out.coverage_assessments().empty() &&
	    target->second->has_collective()) {
		auto* assessment = out.add_coverage_assessments();
		assessment->set_state("CONFLICT");
		*assessment->mutable_target() = input.target();
		assessment->add_reason_codes("clock_order_conflict");
	}
	if (reasons.contains("clock_order_conflict") || reasons.contains("causal_cycle") ||
	    reasons.contains("incomplete_collective") || reasons.contains("collective_descriptor_conflict")) {
		out.clear_peer_gpu_impact_ns();
		out.clear_peer_gpu_impact_upper_ns();
		out.clear_peer_partition_impact_ns();
		out.clear_peer_partition_impact_upper_ns();
	}
	aggregates.check_completion_skew();
	finish_report(result, window, path, evidence, reasons, budget);
}

Solved build(const v1::WindowInput& input, const SolveBudget& budget, GraphCache* cache, const v1::ImpactFilter* impact,
             partition::Trial* trial) {
	Solved solved;
	auto& out = solved.diagnosis;
	out.set_status("PARTIAL");
	out.set_metric_semantics_version(2);
	out.set_graph_revision(input.revision());
	out.set_tenant(input.tenant());
	out.set_job_id(input.job_id());
	if (input.has_stage_read())
		*out.mutable_stage_read() = input.stage_read();
	out.set_clock_quality("unknown");
	*out.mutable_target() = input.target();
	if (!bounded_scope(input, impact)) {
		out.set_status("FAILED");
		out.add_unknown_reasons("invalid_window");
		return solved;
	}
	const Window window(input, budget, out);
	build_graph(solved, window, input, budget, cache, impact, trial);
	bound_report(out, window, budget, impact);
	if (budget.interrupted() || out.unknown_reasons().empty())
		return solved;
	size_t remaining = budget.max_result_bytes - std::min(budget.max_result_bytes, out.ByteSizeLong());
	for (const auto& reason : out.unknown_reasons()) {
		if (out.evidence_gaps_size() >= kMaxEvidenceGaps || reason.size() > 128)
			break;
		if (std::ranges::any_of(out.evidence_gaps(), [&](const auto& gap) { return gap.code() == reason; }))
			continue;
		v1::EvidenceGap gap;
		gap.set_code(reason);
		gap.set_affected_claim(impact ? "downstream_impact" : "critical_path");
		gap.set_begin_ns(input.begin_ns());
		gap.set_end_ns(input.end_ns());
		if (impact)
			*gap.mutable_scope() = impact->resource();
		const auto& id = input.target();
		if (valid(id))
			*gap.add_evidence_refs() = id;
		gap.set_recoverability("historical_evidence_required");
		if (reason.find("budget") != std::string::npos)
			gap.set_recoverability("requery_within_retention");
		else if (reason.find("conflict") != std::string::npos ||
		         reason.find("unsupported") != std::string::npos)
			gap.set_recoverability("requires_correction");
		for (const auto& plan : out.probe_plans()) {
			if (std::ranges::find(plan.covered_gaps(), reason) == plan.covered_gaps().end())
				continue;
			gap.set_recoverability("future_capture");
			gap.add_required_providers(plan.provider());
			*gap.add_evidence_refs() = plan.capability_evidence();
			break;
		}
		// Preserve the v4 fallback gap allowance for byte-stable replay of bounded archives.
		const auto size = gap.ByteSizeLong() + 8;
		if (remaining < size)
			break;
		remaining -= size;
		*out.add_evidence_gaps() = std::move(gap);
	}
	return solved;
}

}  // namespace detail

v1::Diagnosis solve(const v1::WindowInput& input, const SolveBudget& budget) {
	return detail::build(input, budget).diagnosis;
}

}  // namespace etrace::causality
