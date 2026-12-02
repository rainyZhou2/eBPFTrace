#include <cstdlib>
#include <iostream>

#include "analysis/probe_plan.h"
#include "causality/engine.h"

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
	stream_order_and_idempotency();
	generations_and_gaps_prevent_confirmation();
	incompatible_collective_descriptors_never_propagate();
	rejects_outside_wait_and_missing_clock();
	peer_idle_intervals_are_unioned();
	probe_plan_includes_the_required_closure();
}
