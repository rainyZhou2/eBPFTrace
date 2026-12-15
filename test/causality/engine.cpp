#include <cstdlib>
#include <iostream>
#include <limits>

#include "analysis/counterfactual.h"
#include "analysis/probe_plan.h"
#include "causality/engine.h"
#include "causality/resource_graph.h"

namespace v1 = etrace::causality::v1;
using namespace etrace::causality;

namespace {

void require(bool condition, const char* description) {
	if (!condition) {
		std::cerr << description << '\n';
		std::exit(1);
	}
}

v1::WindowInput window() {
	v1::WindowInput input;
	input.set_tenant("tenant");
	input.set_job_id("attempt");
	input.set_end_ns(100);
	input.set_revision(1);
	return input;
}

void stamp(v1::ClockStamp* stamp, uint64_t time) {
	stamp->set_domain("monotonic");
	stamp->set_raw_ns(time);
	stamp->set_normalized_ns(static_cast<int64_t>(time));
	stamp->set_uncertainty_ns(0);
	stamp->set_calibration_epoch(1);
}

v1::Event& event(v1::WindowInput& input, uint64_t seq, uint64_t time, const char* source = "agent") {
	auto& e = *input.add_events();
	e.mutable_id()->set_source_instance(source);
	e.mutable_id()->set_sequence(seq);
	e.set_schema_version(1);
	e.set_host_id(source);
	e.set_job_id(input.job_id());
	e.set_provider("test");
	stamp(e.mutable_stamp(), time);
	return e;
}

v1::Identity stream(uint64_t generation = 1) {
	v1::Identity r;
	r.set_kind("cuda_stream");
	r.set_opaque_id("stream");
	r.set_generation(generation);
	r.set_scope("agent/context");
	return r;
}

v1::Event& kernel(v1::WindowInput& input, uint64_t seq, uint64_t begin, uint64_t end, uint64_t generation = 1) {
	auto& e = event(input, seq, begin);
	*e.add_resources() = stream(generation);
	auto* activity = e.mutable_activity();
	activity->set_activity_kind("kernel");
	activity->set_stream_sequence(seq);
	activity->set_predecessors_complete(true);
	stamp(activity->mutable_end(), end);
	return e;
}

void depends(v1::Event& event, const v1::Event& before, const v1::Identity& r, v1::Relation relation) {
	auto* dependency = event.add_dependencies();
	*dependency->mutable_prerequisite() = before.id();
	*dependency->mutable_resource() = r;
	dependency->set_relation(relation);
}

v1::Identity resource(const char* kind, const char* name, const char* scope = "agent") {
	v1::Identity id;
	id.set_kind(kind);
	id.set_scope(scope);
	id.set_opaque_id(name);
	id.set_generation(1);
	return id;
}

bool has_edge(const v1::Diagnosis& diagnosis, const v1::Event& from, const v1::Event& to, v1::EvidenceGrade grade) {
	for (const auto& edge : diagnosis.edges()) {
		if (edge.prerequisite().SerializeAsString() == from.id().SerializeAsString() &&
		    edge.dependent().SerializeAsString() == to.id().SerializeAsString() && edge.grade() == grade) {
			return true;
		}
	}
	return false;
}

void stream_discovery_respects_bounds_and_ambiguity() {
	auto input = window();
	auto& first = kernel(input, 1, 10, 20);
	auto& last = kernel(input, 2, 20, 30);
	*input.mutable_target() = last.id();
	auto diag = solve(input);
	require(has_edge(diag, first, last, v1::SEMANTIC) && diag.critical_path().duration().lower_ns() == 20,
	        "indexed adjacent commands must connect without supplied dependencies");
	require(solve(input, {.max_edges = 0}).truncated(), "generated edges obey the same budget as supplied edges");
	first.mutable_stamp()->set_uncertainty_ns(2);
	first.mutable_activity()->mutable_end()->set_uncertainty_ns(1);
	diag = solve(input);
	require(diag.critical_path().duration().lower_ns() == 17 && diag.critical_path().duration().upper_ns() == 23,
	        "bounded calibration uncertainty must propagate along the path");
	auto& duplicate = kernel(input, 3, 11, 19);
	duplicate.mutable_activity()->set_stream_sequence(1);
	diag = solve(input);
	require(!has_edge(diag, first, last, v1::SEMANTIC) && !has_edge(diag, duplicate, last, v1::SEMANTIC) &&
	                diag.status() == "PARTIAL",
	        "duplicate stream sequence must not select a winner");
}

void lifetime_must_cover_the_entire_activity() {
	auto input = window();
	auto& first = kernel(input, 1, 10, 20);
	auto& last = kernel(input, 2, 20, 30);
	depends(last, first, stream(), v1::CUDA_STREAM_ORDER);
	*input.mutable_target() = last.id();
	auto& destroy = event(input, 3, 30);
	*destroy.mutable_lifecycle()->mutable_resource() = stream();
	destroy.mutable_lifecycle()->set_action(v1::ResourceLifecycle::DESTROY);
	require(has_edge(solve(input), first, last, v1::SEMANTIC), "activity may finish at destruction");
	stamp(destroy.mutable_stamp(), 25);
	require(!has_edge(solve(input), first, last, v1::SEMANTIC), "destroy during execution breaks identity");
	stamp(destroy.mutable_stamp(), 30);
	destroy.mutable_stamp()->set_domain("other");
	destroy.mutable_stamp()->clear_uncertainty_ns();
	destroy.mutable_stamp()->clear_normalized_ns();
	require(!has_edge(solve(input), first, last, v1::SEMANTIC), "unorderable lifetime cannot certify execution");
}

void matched_operations_and_wait_windows() {
	auto input = window();
	auto& release = event(input, 1, 12);
	auto& acquire = event(input, 2, 15);
	auto lock = resource("lock", "object");
	for (auto* e : {&release, &acquire}) {
		*e->mutable_actor() = resource("thread", e == &release ? "owner" : "waiter");
		*e->add_resources() = lock;
		auto* sync = e->mutable_synchronization();
		sync->set_action(e == &release ? v1::Synchronization::RELEASE : v1::Synchronization::ACQUIRE);
		sync->set_outcome(v1::SATISFIED);
		sync->set_matched_operation("handoff");
	}
	*input.mutable_target() = acquire.id();
	require(has_edge(solve(input), release, acquire, v1::SEMANTIC), "lock handoff uses its operation id");
	acquire.mutable_synchronization()->clear_matched_operation();
	require(has_edge(solve(input), release, acquire, v1::OBSERVED), "unmatched handoff remains an association");
	acquire.mutable_synchronization()->set_matched_operation("handoff");
	release.mutable_resources(0)->set_partial(true);
	require(!has_edge(solve(input), release, acquire, v1::SEMANTIC), "weak lock identity cannot confirm release");
	auto record = resource("cuda_event_record", "record");
	*release.mutable_resources(0) = record;
	*acquire.mutable_resources(0) = record;
	release.mutable_synchronization()->set_action(v1::Synchronization::CUDA_EVENT_COMPLETE);
	acquire.mutable_synchronization()->set_action(v1::Synchronization::CUDA_EVENT_GATE);
	require(has_edge(solve(input), release, acquire, v1::SEMANTIC), "matched record generation must open gate");
	record.set_generation(2);
	*acquire.mutable_resources(0) = record;
	require(!has_edge(solve(input), release, acquire, v1::SEMANTIC), "re-record cannot steal an earlier binding");
	auto wr = resource("rdma_wr", "host:qp:work");
	*release.mutable_resources(0) = wr;
	*acquire.mutable_resources(0) = wr;
	release.mutable_rdma()->set_action(v1::RdmaActivity::COMPLETION);
	release.mutable_rdma()->set_outcome(v1::SATISFIED);
	auto* wait = acquire.mutable_wait();
	*wait->add_prerequisites() = wr;
	wait->set_wait_id("work");
	wait->set_completion_relation(v1::RDMA_COMPLETION);
	wait->set_mode(v1::ALL);
	wait->set_outcome(v1::SATISFIED);
	stamp(wait->mutable_end(), 19);
	require(!has_edge(solve(input), release, acquire, v1::SEMANTIC), "old completion cannot explain a new wait");
	stamp(release.mutable_stamp(), 17);
	require(has_edge(solve(input), release, acquire, v1::SEMANTIC), "the exact WR completion can satisfy a wait");
	auto& post = event(input, 3, 9);
	*post.add_resources() = wr;
	post.mutable_rdma()->set_action(v1::RdmaActivity::POST);
	post.mutable_rdma()->set_outcome(v1::SATISFIED);
	require(has_edge(solve(input), post, release, v1::SEMANTIC), "successful WR posts precede completions");
}

void wake_and_dispatch_are_discovered_independently() {
	auto input = window();
	auto& wake = event(input, 1, 11);
	auto& dispatch = event(input, 2, 16);
	auto& blocked = event(input, 3, 2);
	auto thread = resource("thread", "worker");
	for (auto* e : {&wake, &dispatch, &blocked}) {
		*e->mutable_actor() = thread;
	}
	wake.mutable_transition()->set_previous(v1::BLOCKED);
	wake.mutable_transition()->set_next(v1::RUNNABLE);
	wake.mutable_transition()->set_wait_id("sleep");
	wake.mutable_transition()->set_runnable_id("run");
	dispatch.mutable_transition()->set_previous(v1::RUNNABLE);
	dispatch.mutable_transition()->set_next(v1::RUNNING);
	dispatch.mutable_transition()->set_runnable_id("run");
	auto* wait = blocked.mutable_wait();
	wait->set_mode(v1::ALL);
	wait->set_completion_relation(v1::SCHED_WAKE);
	wait->set_wait_id("sleep");
	wait->set_outcome(v1::SATISFIED);
	stamp(wait->mutable_end(), 11);
	*wait->add_prerequisites() = thread;
	*input.mutable_target() = dispatch.id();
	require(has_edge(solve(input), wake, dispatch, v1::SEMANTIC), "runnable instance closes at switch-in");
	*input.mutable_target() = blocked.id();
	require(solve(input).thread_blocked_ns() == 9, "successful wake must close the matching blocked interval");
}

v1::Event& collective_phase(v1::WindowInput& input, const char* host, uint64_t seq, uint64_t time, uint32_t rank,
                            v1::Phase phase) {
	auto& e = event(input, seq, time, host);
	e.set_point_predecessors_complete(true);
	*e.add_resources() = resource("collective_group", "group", "attempt");
	auto* c = e.mutable_collective();
	c->set_group_uuid("group");
	c->set_membership_epoch(1);
	c->set_sequence_namespace("v1");
	c->add_members(0);
	c->add_members(1);
	c->set_rank(rank);
	c->set_phase(phase);
	c->set_outcome(v1::SATISFIED);
	c->mutable_operation()->set_name("allreduce");
	c->mutable_operation()->set_dtype("fp32");
	c->mutable_operation()->set_count(16);
	return e;
}

void cpu_to_cuda_to_peer_requires_protocol_evidence() {
	auto input = window();
	auto thread = resource("thread", "worker");
	auto command = resource("cuda_command", "session:correlation");
	auto external = resource("cuda_external", "step:stream");
	auto transfer = resource("collective_transfer", "transfer", "attempt");
	auto& ready = collective_phase(input, "agent", 1, 50, 0, v1::DEVICE_READY);
	*ready.add_resources() = external;
	auto& peer = collective_phase(input, "other", 1, 60, 1, v1::TRANSFER);
	auto& queued = event(input, 2, 1);
	*queued.mutable_actor() = thread;
	queued.mutable_execution()->set_kind(v1::CPU_RUNNABLE);
	queued.mutable_execution()->set_predecessors_complete(true);
	stamp(queued.mutable_execution()->mutable_end(), 21);
	auto& api = event(input, 3, 22);
	*api.mutable_actor() = thread;
	*api.add_resources() = command;
	api.mutable_activity()->set_activity_kind("cuda_api");
	api.mutable_activity()->set_predecessors_complete(true);
	stamp(api.mutable_activity()->mutable_end(), 29);
	auto& gpu = kernel(input, 4, 25, 45);
	gpu.mutable_activity()->set_stream_sequence(1);
	*gpu.add_resources() = command;
	*gpu.add_resources() = external;
	*input.mutable_target() = peer.id();
	auto diag = solve(input);
	require(has_edge(diag, ready, peer, v1::OBSERVED) && diag.collectives(0).propagation().empty() &&
	                diag.root_candidates().empty(),
	        "matching descriptors alone must not assert a peer barrier");
	require(has_edge(diag, gpu, ready, v1::OBSERVED) && has_edge(diag, queued, api, v1::OBSERVED) &&
	                diag.critical_path().duration().lower_ns() == 0,
	        "unconfirmed peer context must remain visible without entering the target path");
	*ready.add_resources() = transfer;
	*peer.add_resources() = transfer;
	diag = solve(input);
	require(has_edge(diag, queued, api, v1::SEMANTIC) && has_edge(diag, api, gpu, v1::SEMANTIC) &&
	                has_edge(diag, gpu, ready, v1::SEMANTIC) && has_edge(diag, ready, peer, v1::SEMANTIC),
	        "explicit transfer and command identities link scheduler, launch, execution and peer");
	require(diag.collectives(0).propagation_size() == 1 && diag.root_candidates_size() == 1 &&
	                diag.root_candidates(0).sequence() == 2 && diag.critical_path().duration().lower_ns() == 40,
	        "include the upstream runnable slice without double-counting the overlapping API call");
	queued.mutable_actor()->set_generation(2);
	require(!has_edge(solve(input), queued, api, v1::SEMANTIC), "thread reincarnation invalidates launch ordering");
	ready.mutable_stamp()->clear_normalized_ns();
	ready.mutable_stamp()->clear_uncertainty_ns();
	diag = solve(input);
	require(diag.status() == "PARTIAL" && !diag.critical_path().duration().has_upper_ns(),
	        "protocol order alone cannot certify elapsed time");
	ready.mutable_collective()->set_sequence(1);
	require(!has_edge(solve(input), ready, peer, v1::SEMANTIC),
	        "transfer identity cannot override sequence mismatch");
}

void replay_rejects_invalid_model() {
	const std::vector<SimTask> tasks{
	        {.duration_ns = 1, .prerequisites = {1}},
	        {.duration_ns = std::numeric_limits<uint64_t>::max()},
	};
	require(!simulate_discrete_events(tasks, {}, 0).valid, "duration overflow cannot yield a short makespan");
	require(!validate_baseline_calibration(1, {.calibrated = true}), "a flag cannot replace a baseline");
	require(!simulate_discrete_events({{.duration_ns = 10}}, {{"pool", 2}, {"pool", 1}}, 0).valid,
	        "conflicting capacity cannot be overwritten");
}

void replay_resource_limits_are_calibrated_against_observations() {
	auto input = window();
	auto pool = resource("replay_pool", "copy-engine");
	auto fence = resource("execution_fence", "batch");
	auto& a = kernel(input, 1, 0, 40);
	auto& b = kernel(input, 2, 40, 70, 2);
	b.mutable_activity()->set_stream_sequence(1);
	auto& join = event(input, 3, 70);
	join.mutable_execution()->set_kind(v1::TARGET_BOUNDARY);
	join.mutable_execution()->set_predecessors_complete(true);
	stamp(join.mutable_execution()->mutable_end(), 70);
	*join.add_resources() = fence;
	*input.mutable_target() = join.id();
	for (auto* e : {&a, &b}) {
		*e->add_resources() = fence;
		*e->add_resources() = pool;
		auto* constraint = e->mutable_replay_resource();
		*constraint->mutable_pool() = pool;
		constraint->set_capacity(1);
		constraint->set_discipline(v1::ReplayResource::FIFO_PRIORITY);
		depends(join, *e, fence, v1::EXECUTION_ORDER);
	}
	v1::Intervention change;
	*change.mutable_event() = b.id();
	change.set_reduction_ns(10);
	CalibrationCheck check{.calibrated = true, .observed_baseline_ns = 70};
	const auto predicted = simulate(input, {change}, check);
	require(predicted.status() == "resource_constrained_prediction" && predicted.benefit_ns() == 10 &&
	                predicted.predicted_baseline_ns() == 70 && predicted.scenario_ns() == 60,
	        "a serialized short branch changes the measured completion time");
	check.observed_baseline_ns = 120;
	const auto mismatch = simulate(input, {change}, check);
	require(mismatch.status() == "model_unvalidated" && !mismatch.has_benefit_ns(),
	        "disagreement with measured latency must block the estimate");
	check.observed_baseline_ns = 70;
	b.mutable_replay_resource()->clear_discipline();
	require(!simulate(input, {change}, check).has_benefit_ns(), "missing scheduling policy must block estimates");
}

void missing_stream_sequence_is_only_observed() {
	auto input = window();
	auto& old = kernel(input, 1, 10, 20);
	auto& current = kernel(input, 2, 30, 40);
	old.mutable_activity()->clear_stream_sequence();
	current.mutable_activity()->clear_stream_sequence();
	*input.mutable_target() = current.id();
	const auto diag = solve(input);
	require(has_edge(diag, old, current, v1::OBSERVED) && diag.status() == "PARTIAL",
	        "unordered callbacks support an observation but no stream prefix proof");
	require(diag.critical_path().duration().lower_ns() == 10,
	        "a stream association must not contribute to critical work");
}

void cross_source_lock_order_is_temporal() {
	auto input = window();
	auto left = resource("lock", "left");
	auto right = resource("lock", "right");
	auto a = resource("thread", "a");
	auto b = resource("thread", "b");
	auto& release = event(input, 1, 25, "a-late");
	auto& acquire = event(input, 1, 5, "z-early");
	auto& other = event(input, 1, 7);
	*release.mutable_actor() = a;
	*acquire.mutable_actor() = a;
	*other.mutable_actor() = b;
	for (auto* e : {&release, &acquire, &other}) {
		e->set_host_id("agent");
		*e->add_resources() = e == &other ? right : left;
		auto* sync = e->mutable_synchronization();
		sync->set_outcome(v1::SATISFIED);
		sync->set_action(e == &release ? v1::Synchronization::RELEASE : v1::Synchronization::ACQUIRE);
	}
	auto& wa = event(input, 2, 30);
	auto& wb = event(input, 3, 31);
	for (auto* e : {&wa, &wb}) {
		*e->mutable_actor() = e == &wa ? a : b;
		e->mutable_wait()->set_wait_id("waiting");
		e->mutable_wait()->set_mode(v1::ALL);
		*e->mutable_wait()->add_prerequisites() = e == &wa ? right : left;
	}
	*input.mutable_target() = wa.id();
	auto cycles = [&] {
		v1::Diagnosis out;
		Window win(input, {}, out);
		ResourceGraph graph;
		graph.build(win);
		return graph.detect_cycles();
	};
	require(cycles().empty(), "lexical source order must not resurrect a released mutex");
	stamp(release.mutable_stamp(), 3);
	auto held = cycles();
	require(held.size() == 1 && held.front().confirmed, "latest acquisition must remain effective");
	auto& destroy = event(input, 4, 26);
	*destroy.mutable_lifecycle()->mutable_resource() = left;
	destroy.mutable_lifecycle()->set_action(v1::ResourceLifecycle::DESTROY);
	auto old = cycles();
	require(old.empty() || !old.front().confirmed, "destroyed lock cannot support a confirmed cycle");
}

void skew_alone_does_not_identify_a_peer_cause() {
	auto input = window();
	auto& early = collective_phase(input, "agent", 1, 10, 0, v1::HOST_ARRIVAL);
	auto& late = collective_phase(input, "peer", 1, 30, 1, v1::HOST_ARRIVAL);
	auto& complete = collective_phase(input, "agent", 2, 50, 0, v1::DEVICE_COMPLETE);
	early.mutable_stamp()->set_uncertainty_ns(2);
	late.mutable_stamp()->set_uncertainty_ns(3);
	*input.mutable_target() = complete.id();
	const auto diag = solve(input);
	const auto& group = diag.collectives(0);
	require(group.host_arrival_skew().lower_ns() == 15 && group.host_arrival_skew().upper_ns() == 25,
	        "skew bounds must reflect both host clock uncertainties");
	require(group.propagation().empty() && diag.root_candidates().empty() && !diag.has_peer_gpu_impact_ns() &&
	                diag.status() == "PARTIAL",
	        "an arrival skew cannot establish transfer provenance, loss or an upstream bottleneck");
	require(has_edge(diag, late, complete, v1::OBSERVED),
	        "missing ready evidence retains the peer arrival candidate");
}

void async_gate_binds_completion_to_the_next_command() {
	auto input = window();
	auto& work = kernel(input, 1, 10, 30);
	auto& record = event(input, 2, 31);
	auto& gate = event(input, 3, 20);
	auto& consumer = kernel(input, 4, 40, 50, 2);
	consumer.mutable_activity()->set_stream_sequence(1);
	*record.mutable_actor() = stream();
	*gate.mutable_actor() = stream(2);
	for (auto* e : {&record, &gate}) {
		*e->add_resources() = resource("cuda_event_record", "record");
		auto* sync = e->mutable_synchronization();
		sync->set_action(e == &record ? v1::Synchronization::CUDA_EVENT_COMPLETE
		                              : v1::Synchronization::CUDA_EVENT_GATE);
		sync->set_outcome(v1::SATISFIED);
		sync->set_stream_prefix(e == &record ? 1 : 0);
	}
	*input.mutable_target() = consumer.id();
	auto report = solve(input);
	require(has_edge(report, record, consumer, v1::SEMANTIC) && has_edge(report, work, record, v1::SEMANTIC),
	        "gate enqueue before record completion must still constrain the consumer");
	require(report.critical_path().duration().lower_ns() == 30 && report.evidence_refs_size() == 4,
	        "retain gate as proof without adding host or device wait time");
	*input.mutable_target() = gate.id();
	require(has_edge(solve(input), record, gate, v1::OBSERVED),
	        "asynchronous gate alone only observes the generation binding");
	*input.mutable_target() = consumer.id();
	stamp(consumer.mutable_stamp(), 25);
	require(!has_edge(solve(input), record, consumer, v1::SEMANTIC),
	        "consumer execution before record completion contradicts the gate");
}

void point_to_point_uses_opposite_directions() {
	auto input = window();
	auto& sender = collective_phase(input, "sender", 1, 15, 0, v1::HOST_ARRIVAL);
	auto& receiver = collective_phase(input, "receiver", 1, 20, 1, v1::HOST_ARRIVAL);
	for (auto* e : {&sender, &receiver}) {
		auto* c = e->mutable_collective();
		c->set_sequence_namespace("nccl_v5:p2p:0:1");
		c->mutable_operation()->set_name(e == &sender ? "Send" : "Recv");
		c->mutable_operation()->set_direction(e == &sender ? "send" : "recv");
	}
	*input.mutable_target() = receiver.id();
	auto report = solve(input);
	require(!report.collectives(0).descriptor_conflict() &&
	                report.collectives(0).host_arrival_skew().lower_ns() == 5,
	        "opposite P2P descriptors must agree on sender and receiver");
	receiver.mutable_collective()->mutable_operation()->set_direction("send");
	receiver.mutable_collective()->mutable_operation()->set_name("Send");
	require(solve(input).collectives(0).descriptor_conflict(), "two senders cannot complete a P2P match");
}

void failed_cuda_callbacks_are_not_work() {
	auto input = window();
	auto& error = kernel(input, 1, 5, 35);
	error.mutable_activity()->set_activity_kind("cuda_api_error");
	*input.mutable_target() = error.id();
	const auto diag = solve(input);
	require(diag.status() == "PARTIAL" && diag.root_candidates().empty(),
	        "failed API callbacks must not enter replay or causal attribution");
}

void quota_overlap_is_a_scoped_candidate() {
	auto input = window();
	auto& quota = event(input, 1, 10);
	auto& queue = event(input, 2, 20);
	auto cg = resource("cgroup_cpu", "cg42");
	cg.set_partial(true);
	cg.set_generation(0);
	*quota.add_resources() = cg;
	*quota.add_resources() = resource("cpu_stat_delta", "sample");
	quota.mutable_execution()->set_kind(v1::RESOURCE_SERVICE);
	stamp(quota.mutable_execution()->mutable_end(), 55);
	*queue.add_resources() = cg;
	*queue.mutable_actor() = resource("thread", "worker");
	queue.mutable_execution()->set_kind(v1::CPU_RUNNABLE);
	stamp(queue.mutable_execution()->mutable_end(), 40);
	*input.mutable_target() = queue.id();
	auto report = solve(input);
	require(has_edge(report, quota, queue, v1::INFERRED) && report.critical_path().duration().lower_ns() == 20,
	        "a cgroup counter can explain a probe gap but cannot add critical work");
	quota.mutable_resources(0)->set_opaque_id("cg43");
	require(solve(input).edges().empty(), "an unrelated quota sample cannot explain a runnable interval");
	quota.mutable_resources(0)->set_opaque_id("cg42");
	stamp(quota.mutable_execution()->mutable_end(), 20);
	require(solve(input).edges().empty(), "touching half-open intervals do not overlap");
}

void exec_resets_the_thread_timeline() {
	auto input = window();
	auto& queue = event(input, 1, 10);
	auto& reset = event(input, 2, 21);
	auto& launch = event(input, 3, 30);
	for (auto* e : {&queue, &reset, &launch}) {
		*e->mutable_actor() = resource("thread", "worker");
	}
	queue.mutable_execution()->set_kind(v1::CPU_RUNNABLE);
	stamp(queue.mutable_execution()->mutable_end(), 20);
	reset.mutable_transition()->set_previous(v1::UNKNOWN);
	reset.mutable_transition()->set_next(v1::UNKNOWN);
	reset.mutable_transition()->set_reason("sched_process_exec");
	launch.mutable_activity()->set_activity_kind("cuda_api");
	stamp(launch.mutable_activity()->mutable_end(), 40);
	*input.mutable_target() = launch.id();
	require(!has_edge(solve(input), queue, launch, v1::SEMANTIC),
	        "an exec invalidates pre-exec thread history even when Linux preserves the start timestamp");
}

void host_sync_is_an_observation_without_a_device_prefix() {
	auto input = window();
	auto& sync = kernel(input, 1, 10, 60);
	sync.mutable_activity()->set_activity_kind("cuda_sync");
	sync.mutable_activity()->clear_stream_sequence();
	auto& kernel_after = kernel(input, 2, 70, 85);
	kernel_after.mutable_activity()->clear_stream_sequence();
	*input.mutable_target() = sync.id();
	auto report = solve(input);
	require(report.root_candidates().empty() && report.critical_path().duration().lower_ns() == 0,
	        "CUPTI host sync intervals cannot be billed as kernels");
	*input.mutable_target() = kernel_after.id();
	require(!has_edge(solve(input), sync, kernel_after, v1::OBSERVED),
	        "host sync must not compete with kernel predecessors on device timelines");
}

void reference_only_wait_resources_are_sufficient() {
	auto input = window();
	auto& completion = event(input, 1, 30);
	auto& waiter = event(input, 2, 10);
	auto wr = resource("rdma_wr", "op");
	*completion.add_resources() = wr;
	completion.mutable_rdma()->set_action(v1::RdmaActivity::COMPLETION);
	completion.mutable_rdma()->set_outcome(v1::SATISFIED);
	auto* wait = waiter.mutable_wait();
	wait->set_wait_id("work");
	wait->set_mode(v1::ALL);
	wait->set_outcome(v1::SATISFIED);
	wait->set_completion_relation(v1::RDMA_COMPLETION);
	stamp(wait->mutable_end(), 35);
	*wait->add_prerequisites() = wr;
	*input.mutable_target() = waiter.id();
	require(has_edge(solve(input), completion, waiter, v1::SEMANTIC),
	        "the exact WR in the wait predicate is already a resource declaration");
}

void wait_for_graph_obeys_edge_limit() {
	auto input = window();
	auto& waiter = event(input, 1, 10);
	*waiter.mutable_actor() = resource("thread", "blocked");
	waiter.mutable_wait()->set_mode(v1::ALL);
	*waiter.mutable_wait()->add_prerequisites() = resource("lock", "a");
	*waiter.mutable_wait()->add_prerequisites() = resource("lock", "b");
	*input.mutable_target() = waiter.id();
	require(solve(input, {.max_edges = 1}).truncated(), "unresolved wait edges consume the graph budget too");
}

void transfer_ids_are_local_to_one_collective() {
	auto input = window();
	auto& ready = collective_phase(input, "source", 1, 20, 0, v1::DEVICE_READY);
	auto& other = collective_phase(input, "source", 2, 21, 0, v1::DEVICE_READY);
	auto& transfer = collective_phase(input, "receiver", 1, 30, 1, v1::TRANSFER);
	other.mutable_collective()->set_sequence_namespace("other");
	for (auto* e : {&ready, &other, &transfer}) {
		*e->add_resources() = resource("collective_transfer", "link", "attempt");
	}
	*input.mutable_target() = transfer.id();
	auto report = solve(input);
	require(has_edge(report, ready, transfer, v1::SEMANTIC) && !has_edge(report, other, transfer, v1::SEMANTIC),
	        "the same transfer token can occur independently in different sequence namespaces");
}

void peer_candidate_limit_is_visible() {
	auto input = window();
	for (uint32_t i = 0; i < 20; ++i) {
		auto& e = collective_phase(input, "node", i + 1, i + 1, i, i == 19 ? v1::TRANSFER : v1::DEVICE_READY);
		for (uint32_t rank = 2; rank < 20; ++rank) {
			e.mutable_collective()->add_members(rank);
		}
		*input.mutable_target() = e.id();
	}
	auto report = solve(input);
	require(report.truncated() && report.edges_size() <= 16 && report.collectives(0).propagation().empty(),
	        "saturated peer context must be reported without promotion to semantic edges");
}

void stream_order_and_idempotency() {
	auto input = window();
	auto& first = kernel(input, 1, 0, 40);
	auto& last = kernel(input, 2, 40, 50);
	depends(last, first, stream(), v1::CUDA_STREAM_ORDER);
	*input.mutable_target() = last.id();
	*input.add_events() = first;
	input.mutable_events()->SwapElements(0, 1);
	auto diagnosis = solve(input);
	require(diagnosis.status() == "COMPLETE", "reordered and repeated inputs should remain complete");
	require(diagnosis.coverage().duplicate_events() == 1, "one retry should be deduplicated");
	require(diagnosis.edges_size() == 1 && diagnosis.edges(0).grade() == v1::SEMANTIC,
	        "stream prefix should have one semantic edge");
	require(diagnosis.critical_path().duration().upper_ns() == 50, "path must include both kernels");

	v1::Intervention change;
	*change.mutable_event() = first.id();
	change.set_reduction_ns(10);
	const auto uncalibrated = simulate(input, {change}, false);
	require(!uncalibrated.has_benefit_ns(), "an uncalibrated model must suppress numerical benefits");
	require(simulate(input, {change}, true).benefit_ns() == 10, "calibrated fixed-DAG replay should save ten");
}

void generations_and_gaps_prevent_confirmation() {
	auto input = window();
	auto& first = kernel(input, 1, 0, 20);
	auto& last = kernel(input, 3, 30, 40, 2);
	depends(last, first, stream(), v1::CUDA_STREAM_ORDER);
	*input.mutable_target() = last.id();
	auto diagnosis = solve(input);
	require(diagnosis.status() == "PARTIAL", "incomplete coverage must mark the diagnosis partial");
	require(diagnosis.coverage().sources_with_gaps() == 1, "sequence gap must be visible");
	require(diagnosis.edges_size() == 1 && diagnosis.edges(0).grade() != v1::SEMANTIC,
	        "different stream generations must never merge");
	require(!diagnosis.critical_path().duration().has_upper_ns(), "coverage gap must leave upper bound open");
}

void incompatible_collective_descriptors_never_propagate() {
	auto input = window();
	auto& first = event(input, 1, 5, "host1");
	auto& last = event(input, 1, 15, "host2");
	for (auto* e : {&first, &last}) {
		auto* c = e->mutable_collective();
		c->set_group_uuid("group");
		c->set_membership_epoch(1);
		c->set_sequence_namespace("provider1");
		c->add_members(0);
		c->add_members(1);
		c->mutable_operation()->set_name("allreduce");
		c->mutable_operation()->set_dtype("fp32");
		c->mutable_operation()->set_count(16);
	}
	first.mutable_collective()->set_phase(v1::DEVICE_READY);
	last.mutable_collective()->set_phase(v1::TRANSFER);
	last.mutable_collective()->set_rank(1);
	last.mutable_collective()->mutable_operation()->set_count(32);
	v1::Identity resource;
	resource.set_kind("collective_group");
	resource.set_scope(input.job_id());
	resource.set_opaque_id("group");
	resource.set_generation(1);
	*first.add_resources() = resource;
	*last.add_resources() = resource;
	depends(last, first, resource, v1::COLLECTIVE_PHASE);
	*input.mutable_target() = last.id();
	auto diagnosis = solve(input);
	require(diagnosis.collectives_size() == 1 && diagnosis.collectives(0).descriptor_conflict(),
	        "descriptor mismatch must survive aggregation");
	require(diagnosis.collectives(0).propagation().empty(), "descriptor mismatch must reject propagation");
}

void rejects_outside_wait_and_missing_clock() {
	auto input = window();
	auto& wake = event(input, 1, 5);
	auto& waiter = event(input, 2, 10);
	v1::Identity thread;
	thread.set_kind("thread");
	thread.set_scope("agent/pidns");
	thread.set_opaque_id("thread");
	thread.set_generation(1);
	*wake.mutable_actor() = thread;
	*waiter.mutable_actor() = thread;
	wake.mutable_transition()->set_previous(v1::BLOCKED);
	wake.mutable_transition()->set_next(v1::RUNNABLE);
	wake.mutable_transition()->set_wait_id("wait");
	wake.set_point_predecessors_complete(true);
	auto* wait = waiter.mutable_wait();
	wait->set_wait_id("wait");
	wait->set_mode(v1::ALL);
	wait->set_outcome(v1::SATISFIED);
	wait->set_completion_relation(v1::SCHED_WAKE);
	*wait->add_prerequisites() = thread;
	stamp(wait->mutable_end(), 20);
	depends(waiter, wake, thread, v1::SCHED_WAKE);
	*input.mutable_target() = waiter.id();
	const auto invalid = solve(input);
	require(invalid.edges(0).grade() != v1::SEMANTIC, "wake before a blocking instance must be rejected");

	stamp(wake.mutable_stamp(), 20);
	const auto valid = solve(input);
	require(valid.edges(0).grade() == v1::SEMANTIC, "matched wake must satisfy the scheduler wait");
	require(valid.thread_blocked_ns() == 10, "scheduler blocking time is distinct from path duration");
	wake.mutable_stamp()->clear_uncertainty_ns();
	wake.mutable_stamp()->clear_normalized_ns();
	const auto uncalibrated = solve(input);
	require(uncalibrated.status() == "PARTIAL" && !uncalibrated.critical_path().duration().has_upper_ns(),
	        "raw timestamps cannot certify wall-clock window membership");
}

void peer_idle_intervals_are_unioned() {
	auto input = window();
	auto& first = event(input, 1, 15, "host1");
	auto& last = event(input, 1, 40, "host2");
	for (auto* e : {&first, &last}) {
		e->set_point_predecessors_complete(true);
		auto* c = e->mutable_collective();
		c->set_group_uuid("group");
		c->set_membership_epoch(1);
		c->set_sequence_namespace("provider1");
		c->add_members(0);
		c->add_members(1);
		c->mutable_operation()->set_name("allreduce");
		c->mutable_operation()->set_dtype("fp32");
		c->mutable_operation()->set_count(16);
	}
	first.mutable_collective()->set_phase(v1::DEVICE_READY);
	last.mutable_collective()->set_phase(v1::TRANSFER);
	last.mutable_collective()->set_rank(1);
	v1::Identity group;
	group.set_kind("collective_group");
	group.set_scope(input.job_id());
	group.set_opaque_id("group");
	group.set_generation(1);
	*first.add_resources() = group;
	*last.add_resources() = group;
	depends(last, first, group, v1::COLLECTIVE_PHASE);
	v1::Identity gpu;
	gpu.set_kind("gpu");
	gpu.set_scope("nvidia");
	gpu.set_opaque_id("device");
	gpu.set_generation(1);
	*last.mutable_collective()->mutable_device() = gpu;
	for (uint64_t seq = 2; seq <= 3; ++seq) {
		auto& idle = event(input, seq, seq == 2 ? 10 : 20, "host2");
		auto* stall = idle.mutable_device_stall();
		*stall->mutable_upstream_phase() = first.id();
		*stall->mutable_blocked_phase() = last.id();
		*stall->mutable_device() = gpu;
		*stall->mutable_physical_device() = gpu;
		stall->set_activity_coverage_complete(true);
		stamp(stall->mutable_end(), seq == 2 ? 25 : 30);
	}
	*input.mutable_target() = last.id();
	auto measured = solve(input);
	require(measured.has_peer_gpu_impact_ns() && measured.peer_gpu_impact_ns() == 20,
	        "overlapping attributed idle slices must count once per device");

	auto& work = event(input, 4, 24, "host2");
	*work.add_resources() = gpu;
	work.mutable_activity()->set_activity_kind("kernel");
	stamp(work.mutable_activity()->mutable_end(), 27);
	require(!solve(input).has_peer_gpu_impact_ns(), "an observed kernel must contradict overlapping idle coverage");
}

void probe_plan_includes_the_required_closure() {
	auto input = window();
	auto& observation = event(input, 1, 5);
	auto* capability = observation.mutable_capabilities();
	auto* completion = capability->add_sources();
	completion->set_name("completion");
	completion->set_configurable(true);
	completion->set_estimated_events_per_second(10);
	completion->add_resolves("missing_prerequisite");
	completion->add_prerequisites("creation");
	auto* creation = capability->add_sources();
	creation->set_name("creation");
	creation->set_configurable(true);
	creation->set_estimated_events_per_second(20);
	auto accepted = plan_probes(observation, {"missing_prerequisite"}, 30, 2, 30);
	require(accepted.sources_size() == 2 && accepted.sources(0) == "creation" &&
	                accepted.sources(1) == "completion",
	        "probe plan must enable prerequisites before the selected source");
	require(plan_probes(observation, {"missing_prerequisite"}, 29, 2, 30).sources().empty(),
	        "budget must include the prerequisite's cost");
	creation->add_prerequisites("completion");
	require(plan_probes(observation, {"missing_prerequisite"}, 100, 2, 30).sources().empty(),
	        "cyclic probe dependencies must be rejected");
}

}  // namespace

int main() {
	transfer_ids_are_local_to_one_collective();
	peer_candidate_limit_is_visible();
	host_sync_is_an_observation_without_a_device_prefix();
	reference_only_wait_resources_are_sufficient();
	wait_for_graph_obeys_edge_limit();
	quota_overlap_is_a_scoped_candidate();
	exec_resets_the_thread_timeline();
	point_to_point_uses_opposite_directions();
	failed_cuda_callbacks_are_not_work();
	async_gate_binds_completion_to_the_next_command();
	missing_stream_sequence_is_only_observed();
	cross_source_lock_order_is_temporal();
	skew_alone_does_not_identify_a_peer_cause();

	replay_resource_limits_are_calibrated_against_observations();
	replay_rejects_invalid_model();
	stream_discovery_respects_bounds_and_ambiguity();
	lifetime_must_cover_the_entire_activity();
	matched_operations_and_wait_windows();
	wake_and_dispatch_are_discovered_independently();
	cpu_to_cuda_to_peer_requires_protocol_evidence();

	stream_order_and_idempotency();
	generations_and_gaps_prevent_confirmation();
	incompatible_collective_descriptors_never_propagate();
	rejects_outside_wait_and_missing_clock();
	peer_idle_intervals_are_unioned();
	probe_plan_includes_the_required_closure();
}
