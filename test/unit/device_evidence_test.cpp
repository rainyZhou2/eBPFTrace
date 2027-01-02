#include <gtest/gtest.h>

#include <algorithm>
#include <string>
#include <utility>
#include <vector>

#include "app/graph_worker.h"
#include "causality/engine.h"
#include "causality/manifest.h"
#include "causality/partition/execution.h"
#include "causality/solver_policy.h"
#include "causality/window.h"
#include "core/causality/facts.h"
#include "platform/digest.h"
#include "toolkit/replay_service.h"

namespace etrace::causality {
namespace {
class DeviceEvidence : public testing::Test {
protected:
	v1::WindowInput input;
	v1::Identity gpu;
	SolveBudget budget;

	static void stamp(v1::ClockStamp* s, int64_t t) {
		s->set_raw_ns(t);
		s->set_normalized_ns(t);
		s->set_domain("unix");
		s->set_calibration_epoch(1);
		s->set_uncertainty_ns(0);
	}
	v1::Event& add(std::string source, int seq, int t, std::string provider) {
		auto& e = *input.add_events();
		e.set_host_id("host");
		e.set_job_id("job");
		e.set_schema_version(1);
		e.set_provider(provider);
		e.mutable_id()->set_source_instance(source);
		e.mutable_id()->set_sequence(seq);
		stamp(e.mutable_stamp(), t);
		return e;
	}
	void SetUp() override {
		input.set_tenant("tenant");
		input.set_job_id("job");
		input.set_revision(1);
		input.set_end_ns(101);
		gpu.set_kind("gpu");
		gpu.set_scope("host");
		gpu.set_generation(1);
		gpu.set_opaque_id("gpu0");
		for (int i = 0; i < 3; ++i) {
			auto& e = add(i == 1 ? "peer" : "local", i == 2 ? 2 : 1,
			              i == 0   ? 10
			              : i == 1 ? 90
			                       : 95,
			              "etrace-pytorch");
			auto* c = e.mutable_collective();
			e.set_point_predecessors_complete(true);
			auto* group = e.add_resources();
			group->set_kind("collective_group");
			group->set_scope("job");
			group->set_generation(1);
			group->set_opaque_id("g");
			c->set_group_uuid("g");
			c->set_membership_epoch(1);
			c->set_sequence_namespace("torch_pg:all_reduce");
			c->set_rank(i == 1);
			c->add_members(0);
			c->add_members(1);
			c->set_phase(i == 2 ? v1::DEVICE_COMPLETE : v1::DEVICE_READY);
			c->set_outcome(v1::SATISFIED);
			c->set_bytes(4);
			c->mutable_operation()->set_name("all_reduce");
			c->mutable_operation()->set_dtype("float32");
			c->mutable_operation()->set_count(1);
			*c->mutable_device() = gpu;
			if (i == 1) {
				e.set_host_id("remote");
				c->mutable_device()->set_scope("remote");
			}
			*input.mutable_target() = e.id();
		}
	}
	v1::Event& activity(int seq, int from, int to, std::string kind = "cuda_kernel") {
		auto& e = add("activities", seq, from, "etrace-cupti");
		*e.add_resources() = gpu;
		e.mutable_activity()->set_activity_kind(kind);
		stamp(e.mutable_activity()->mutable_end(), to);
		return e;
	}
	void attest(bool with_pulse = true, int until = 99) {
		budget.device_sources.push_back({"job", "host", "gpu0", 1, "activities", 3, "proof"});
		std::string stream;
		int count = 0;
		for (const auto& e : input.events()) {
			if (e.has_activity()) {
				++count;
				stream += activity_record(e);
			}
		}
		auto& open = add("proof", 1, 1, "etrace-device-coverage");
		auto* m = open.mutable_coverage_manifest();
		m->set_source("activities");
		m->set_epoch(3);
		*m->mutable_scope() = gpu;
		for (auto name : {"compute", "copy", "communication"})
			m->add_classes(name);
		m->set_first_seq(1);
		m->set_close_kind(v1::CoverageManifest::OPEN);
		m->set_exclusive(true);
		auto& close = add("proof", 2, 100, "etrace-device-coverage");
		auto* end = close.mutable_coverage_manifest();
		*end = *m;
		end->set_close_kind(v1::CoverageManifest::NATURAL_COMPLETION);
		end->set_last_seq(count);
		end->set_event_count(count);
		end->set_digest(sha256_hex(stream));
		stamp(end->mutable_watermark(), until);
		auto& block = add("proof", 3, 20, "etrace-device-coverage");
		auto* s = block.mutable_device_stall();
		*s->mutable_device() = gpu;
		*s->mutable_physical_device() = gpu;
		*s->mutable_upstream_phase() = input.events(1).id();
		*s->mutable_blocked_phase() = input.target();
		*s->add_coverage_refs() = open.id();
		*s->add_coverage_refs() = close.id();
		s->set_evidence_version(1);
		s->set_interval_kind(v1::DeviceStall::PROTOCOL_BLOCKED);
		stamp(s->mutable_end(), 80);
		if (with_pulse)
			heartbeat("session", 1, "activities", count, until);
	}
	v1::Event& heartbeat(std::string session, int seq, std::string source, int count, int until) {
		auto& e = add(session, seq, until, "etrace-cupti");
		*e.add_resources() = gpu;
		e.mutable_activity()->set_activity_kind("coverage_heartbeat");
		auto& pulse = *e.mutable_activity()->mutable_coverage_heartbeat();
		pulse.set_source(source);
		pulse.set_epoch(3);
		pulse.set_last_seq(count);
		pulse.set_event_count(count);
		pulse.set_agent_received(count);
		pulse.set_agent_persisted(count);
		stamp(pulse.mutable_watermark(), until);
		return e;
	}
	static const v1::Claim* lookup(const v1::Diagnosis& d, std::string_view kind) {
		for (auto& c : d.claims())
			if (c.kind() == kind)
				return &c;
		return nullptr;
	}
};

TEST_F(DeviceEvidence, HostSynchronizationCannotProveDeviceLoss) {
	auto& e = add("offcpu", 1, 5, "etrace.offcpu");
	e.mutable_observation()->set_kind(v1::ObservedInterval::GPU_HOST_WAIT);
	stamp(e.mutable_observation()->mutable_end(), 100);
	*input.mutable_target() = e.id();
	activity(1, 5, 95);
	const auto d = solve(input);
	const auto* host = lookup(d, "host_wait_ns");
	ASSERT_NE(host, nullptr);
	EXPECT_EQ(host->level(), "L0");
	EXPECT_EQ(host->bounds().lower_ns(), 95U);
	EXPECT_EQ(d.status(), "PARTIAL");
	EXPECT_FALSE(d.has_peer_gpu_impact_ns());
	EXPECT_FALSE(d.has_critical_path_delay_ns());
	EXPECT_TRUE(d.root_candidates().empty());
	EXPECT_TRUE(d.ranked_causes().empty());
}

TEST_F(DeviceEvidence, FullComputeOverlapRequiresCompleteActivityEvidenceForZero) {
	activity(1, 10, 90);
	attest();
	partition::Trial trial{8};
	auto report = partition::compare(input, budget, trial);
	EXPECT_EQ(trial.status, partition::Status::ok);
	EXPECT_GT(trial.boundary_edges, 0U);
	ASSERT_TRUE(report.has_peer_gpu_impact_ns());
	EXPECT_EQ(report.peer_gpu_impact_ns(), 0U);
	input.mutable_events()->RemoveLast();
	report = partition::compare(input, budget, trial);
	EXPECT_EQ(trial.status, partition::Status::ok);
	EXPECT_FALSE(report.has_peer_gpu_impact_ns());
}

TEST_F(DeviceEvidence, PagedDeviceCoverageMatchesSingleCardAndReplaysOnlySealedPolicies) {
	activity(1, 25, 35);
	attest();
	const auto expected = solve(input, budget);
	ASSERT_TRUE(expected.has_peer_gpu_impact_ns());
	for (size_t n : {255, 256, 257, 1024}) {
		SCOPED_TRACE(n);
		while (budget.device_sources.size() < n) {
			const auto i = budget.device_sources.size();
			const auto suffix = std::to_string(i);
			budget.device_sources.push_back({"job", "a-" + std::to_string(i / 8), "gpu-" + suffix, 1,
			                                 "activities-" + suffix, 3, "proof-" + suffix});
		}
		partition::Trial trial{8};
		auto report = partition::compare(input, budget, trial);
		EXPECT_EQ(trial.status, partition::Status::ok);
		EXPECT_EQ(report.SerializeAsString(), expected.SerializeAsString());
		auto window = input;
		pin_solver_policy(window, budget);
		SolveBudget replay;
		if (n > kDeviceSourceLimit) {
			EXPECT_FALSE(restore_solver_policy(window, replay));
		}
		seal_snapshot(window, 123);
		ASSERT_TRUE(restore_solver_policy(window, replay));
		EXPECT_EQ(replay.device_sources.size(), n);
		EXPECT_EQ(solve(input, replay).SerializeAsString(), expected.SerializeAsString());
	}
	budget.device_sources.back().source = budget.device_sources.front().attestor;
	auto window = input;
	pin_solver_policy(window, budget);
	seal_snapshot(window, 123);
	SolveBudget replay;
	EXPECT_FALSE(restore_solver_policy(window, replay));
	partition::Trial trial{8};
	auto report = partition::compare(input, budget, trial);
	EXPECT_EQ(trial.status, partition::Status::mismatch);
	EXPECT_FALSE(report.has_peer_gpu_impact_ns());
}

TEST_F(DeviceEvidence, WorkloadBoundaryRequiresTheSameProcessContextAndStreamGeneration) {
	input.clear_events();
	auto& activity = add("activities", 1, 25, "etrace-cupti");
	activity.mutable_activity()->set_activity_kind("cuda_kernel");
	activity.mutable_activity()->set_predecessors_complete(true);
	stamp(activity.mutable_activity()->mutable_end(), 35);
	auto& event = add("request", 1, 20, "etrace-workload");
	event.set_contract_revision(1);
	auto& phase = *event.mutable_workload_phase();
	phase.set_workload_kind("training");
	phase.set_engine_epoch(1);
	phase.set_engine_version("v1");
	phase.set_run_key("train");
	phase.set_unit_key("unit");
	phase.set_phase("STEP");
	phase.set_attempt(1);
	phase.set_measurement_scope("training");
	phase.set_result(v1::SATISFIED);
	stamp(phase.mutable_end(), 40);
	*phase.mutable_boundary_ref() = activity.id();
	*input.mutable_target() = event.id();
	for (auto* e : {&activity, &event}) {
		auto& scope = *e->mutable_execution_scope();
		scope.set_host_boot_id("boot");
		scope.set_host_tgid(11);
		scope.set_namespace_tgid(1);
		scope.set_pid_namespace(77);
		auto& p = *scope.mutable_process();
		p.set_kind("process");
		p.set_scope("host");
		p.set_generation(9);
		p.set_opaque_id("boot:11");
		*scope.mutable_physical_device() = gpu;
		*scope.mutable_device() = gpu;
		*e->add_resources() = gpu;
		auto& context = *scope.mutable_context();
		context.set_kind("cuda_context");
		context.set_generation(1);
		context.set_scope("host");
		context.set_opaque_id("session:22");
		*e->add_resources() = context;
		auto& stream = *scope.mutable_stream();
		stream.set_kind("cuda_stream");
		stream.set_generation(5);
		stream.set_scope("host");
		stream.set_opaque_id("session:22:0");
		*e->add_resources() = stream;
	}
	EXPECT_EQ(solve(input).edges_size(), 1);
	auto& scope = *event.mutable_execution_scope();
	scope.mutable_process()->set_generation(10);
	EXPECT_TRUE(solve(input).edges().empty());
	scope.mutable_process()->set_generation(9);
	scope.mutable_stream()->set_generation(6);
	event.mutable_resources(2)->set_generation(6);
	EXPECT_TRUE(solve(input).edges().empty());
	scope.mutable_stream()->set_opaque_id("session:23:0");
	event.mutable_resources(2)->set_opaque_id("session:23:0");
	EXPECT_FALSE(valid(event));
}

TEST_F(DeviceEvidence, PartitionMustBeBoundToTheRegisteredPhysicalGeneration) {
	auto parent = gpu;
	parent.set_opaque_id("card");
	parent.set_generation(9);
	gpu.set_kind("gpu_partition");
	for (int i : {0, 2})
		*input.mutable_events(i)->mutable_collective()->mutable_device() = gpu;
	activity(1, 25, 35);
	attest();
	*input.mutable_events(6)->mutable_device_stall()->mutable_physical_device() = parent;
	EXPECT_FALSE(solve(input, budget).has_peer_gpu_impact_ns());
	auto cfg = config::parse<app::graph_worker::Config>(R"(
tenant: tenant
storage:
  driver: clickhouse
  options: {addrs: ["localhost:9000"], causality_enabled: true}
device_sources:
  - {job: job, host: host, device: gpu0, generation: 1, source: activities, epoch: 3, attestor: proof, physical_device: card, physical_generation: 9}
)");
	auto result = solve(input, cfg.budget);
	ASSERT_TRUE(result.has_peer_partition_impact_ns()) << result.DebugString();
	EXPECT_FALSE(result.has_peer_gpu_impact_ns());
	EXPECT_EQ(result.peer_partition_impact_ns(), 50u);
	EXPECT_EQ(result.peer_partition_impact_upper_ns(), 50u);
	input.mutable_events(6)->mutable_device_stall()->mutable_physical_device()->set_generation(8);
	EXPECT_FALSE(solve(input, cfg.budget).has_peer_gpu_impact_ns());
	EXPECT_FALSE(solve(input, cfg.budget).has_peer_partition_impact_ns());
}

TEST_F(DeviceEvidence, ProgressServiceRequiresUniqueDeviceBoundParent) {
	auto& done = *input.mutable_events(2);
	auto& work = add("local", 3, 50, "etrace-pytorch");
	*work.add_resources() = gpu;
	auto* r = work.add_resources();
	r->set_kind("communication_progress");
	r->set_opaque_id("step");
	r->set_scope("host");
	r->set_generation(1);
	*done.add_resources() = *r;
	*done.mutable_collective()->mutable_progress_service() = work.id();
	work.mutable_execution()->set_kind(v1::RESOURCE_SERVICE);
	work.mutable_execution()->set_predecessors_complete(true);
	stamp(work.mutable_execution()->mutable_end(), 60);
	auto linked = [&]() {
		auto report = solve(input);
		return std::ranges::any_of(report.edges(), [&](const auto& edge) {
			return edge.grade() == v1::SEMANTIC && key(edge.prerequisite()) == key(work.id());
		});
	};
	EXPECT_TRUE(linked());
	auto report = solve(input);
	auto* service = lookup(report, "communication_service_ns");
	ASSERT_NE(service, nullptr);
	EXPECT_EQ(service->bounds().lower_ns(), 10u);
	attest();
	EXPECT_EQ(solve(input, budget).peer_gpu_impact_ns(), 50u);
	work.mutable_resources(0)->set_generation(2);
	EXPECT_FALSE(linked());
	const auto stale = solve(input, budget);
	EXPECT_FALSE(stale.has_peer_gpu_impact_ns());
	EXPECT_FALSE(stale.has_peer_gpu_impact_upper_ns());
	ASSERT_NE(lookup(stale, "exposed_wait_ns"), nullptr);
	EXPECT_FALSE(lookup(stale, "exposed_wait_ns")->has_bounds());
}

TEST_F(DeviceEvidence, MeasuredProgressUnionsIntervalsAndRejectsAnIncompleteSet) {
	auto& done = *input.mutable_events(2);
	auto& token = *done.add_resources();
	token.set_kind("communication_progress");
	token.set_opaque_id("step");
	token.set_scope("host");
	token.set_generation(1);
	auto interval = [&](int seq, int from, int to) {
		auto& work = add("local", seq, from, "etrace-pytorch");
		*work.add_resources() = gpu;
		*work.add_resources() = token;
		work.mutable_execution()->set_kind(v1::RESOURCE_SERVICE);
		work.mutable_execution()->set_predecessors_complete(true);
		stamp(work.mutable_execution()->mutable_end(), to);
		*done.mutable_collective()->add_progress_services() = work.id();
	};
	interval(3, 30, 40);
	interval(4, 36, 42);
	interval(5, 55, 65);
	activity(1, 34, 39);
	attest();
	auto report = solve(input, budget);
	const auto* service = lookup(report, "communication_service_ns");
	ASSERT_NE(service, nullptr);
	EXPECT_EQ(service->bounds().lower_ns(), 22u);
	ASSERT_TRUE(report.has_peer_gpu_impact_ns());
	EXPECT_EQ(report.peer_gpu_impact_ns(), 38u);
	EXPECT_EQ(report.peer_gpu_impact_upper_ns(), 38u);
	auto reordered = input;
	std::reverse(reordered.mutable_events()->begin(), reordered.mutable_events()->end());
	EXPECT_EQ(solve(reordered, budget).peer_gpu_impact_ns(), 38u);
	auto expect_unverified = [&]() {
		const auto diagnosis = solve(input, budget);
		EXPECT_FALSE(lookup(diagnosis, "communication_service_ns"));
		EXPECT_FALSE(diagnosis.has_peer_gpu_impact_ns());
		EXPECT_FALSE(diagnosis.has_peer_gpu_impact_upper_ns());
		const auto* compute = lookup(diagnosis, "overlapped_compute_ns");
		ASSERT_NE(compute, nullptr);
		EXPECT_EQ(compute->bounds().lower_ns(), 5u);
		const auto* loss = lookup(diagnosis, "exposed_wait_ns");
		ASSERT_NE(loss, nullptr);
		EXPECT_FALSE(loss->has_bounds());
		EXPECT_NE(std::ranges::find(loss->reason_codes(), "communication_progress_unknown"),
		          loss->reason_codes().end());
	};
	input.mutable_events(4)->mutable_resources(0)->set_generation(2);
	EXPECT_FALSE(lookup(solve(input), "communication_service_ns"));
	expect_unverified();
	input.mutable_events(4)->mutable_resources(0)->set_generation(1);
	done.mutable_collective()->mutable_progress_services(1)->set_sequence(20);
	EXPECT_FALSE(lookup(solve(input), "communication_service_ns"));
	expect_unverified();
	done.mutable_collective()->clear_progress_services();
	expect_unverified();
}

TEST_F(DeviceEvidence, SeparatesElapsedSkewAndLoss) {
	for (int t : {5, 10, 90}) {
		stamp(input.mutable_events(1)->mutable_stamp(), t);
		auto result = solve(input);
		auto delay = lookup(result, "peer_arrival_delay_ns");
		auto duration = lookup(result, "collective_elapsed_ns");
		ASSERT_NE(delay, nullptr);
		ASSERT_NE(duration, nullptr);
		EXPECT_EQ(duration->bounds().lower_ns(), 85u);
		EXPECT_EQ(delay->bounds().lower_ns(), t == 90 ? 80u : 0u);
		EXPECT_EQ(delay->bounds().upper_ns(), t == 90 ? 80u : 0u);
		EXPECT_FALSE(result.has_peer_gpu_impact_ns());
		auto* loss = lookup(result, "exposed_wait_ns");
		ASSERT_NE(loss, nullptr);
		EXPECT_TRUE(loss->level().empty());
		EXPECT_FALSE(loss->has_bounds());
	}
}

TEST_F(DeviceEvidence, SubtractsAllWorkAndDeduplicatesReorderedEvidence) {
	activity(1, 25, 35);
	activity(2, 50, 60);
	attest();
	EXPECT_FALSE(solve(input).has_peer_gpu_impact_ns());
	auto duplicate = input.events(7);
	*input.add_events() = duplicate;
	duplicate.mutable_id()->set_sequence(4);
	*input.add_events() = duplicate;
	std::reverse(input.mutable_events()->begin(), input.mutable_events()->end());
	auto d = solve(input, budget);
	ASSERT_TRUE(d.has_peer_gpu_impact_ns()) << d.DebugString();
	EXPECT_EQ(d.peer_gpu_impact_ns(), 40u);
	auto* loss = lookup(d, "exposed_wait_ns");
	ASSERT_NE(loss, nullptr);
	EXPECT_EQ(loss->level(), "L1");
	ASSERT_EQ(d.coverage_assessments_size(), 1);
	std::vector<std::pair<int64_t, int64_t>> exposed, masked;
	for (auto& slice : d.coverage_assessments(0).intervals()) {
		if (slice.kind() == v1::CoverageAssessment::EXPOSED)
			exposed.emplace_back(slice.begin_ns(), slice.end_ns());
		if (slice.kind() == v1::CoverageAssessment::MASKED)
			masked.emplace_back(slice.begin_ns(), slice.end_ns());
	}
	EXPECT_EQ(exposed, (decltype(exposed){{20, 25}, {35, 50}, {60, 80}}));
	EXPECT_EQ(masked, (decltype(masked){{25, 35}, {50, 60}}));
	EXPECT_EQ(d.metric_semantics_version(), 2u);
}
TEST_F(DeviceEvidence, BoundsSubtractInnerAndOuterWorkSeparately) {
	auto& work = activity(1, 25, 35);
	work.mutable_stamp()->set_uncertainty_ns(1);
	work.mutable_activity()->mutable_end()->set_uncertainty_ns(2);
	attest();
	auto d = solve(input, budget);
	ASSERT_TRUE(d.has_peer_gpu_impact_ns()) << d.DebugString();
	EXPECT_EQ(d.peer_gpu_impact_ns(), 47u);
	EXPECT_EQ(d.peer_gpu_impact_upper_ns(), 53u);
	ASSERT_NE(lookup(d, "exposed_wait_ns"), nullptr);
	EXPECT_EQ(lookup(d, "exposed_wait_ns")->bounds().upper_ns(), 53u);
}

TEST_F(DeviceEvidence, OfflineAuthorityComesOnlyFromTheReader) {
	auto& work = activity(1, 25, 35);
	work.mutable_stamp()->set_uncertainty_ns(1);
	work.mutable_activity()->mutable_end()->set_uncertainty_ns(2);
	attest();
	pin_solver_policy(input, budget);
	seal_snapshot(input, 123);
	EXPECT_FALSE(toolkit::replay(input).has_peer_gpu_impact_ns());
	toolkit::ReplayOptions options;
	options.reader_devices = budget.device_sources;
	auto result = toolkit::replay(input, options);
	ASSERT_TRUE(result.has_peer_gpu_impact_ns());
	EXPECT_EQ(result.peer_gpu_impact_ns(), 47u);
	EXPECT_EQ(result.peer_gpu_impact_upper_ns(), 53u);
	options.reader_devices.front().generation++;
	EXPECT_FALSE(toolkit::replay(input, options).has_peer_gpu_impact_ns());
	options.reader_devices.front().job = "other";
	EXPECT_THROW(toolkit::replay(input, options), toolkit::InvalidInput);
	options.reader_devices = budget.device_sources;
	input.set_targeted_slice(true);
	seal_snapshot(input, 123);
	EXPECT_FALSE(toolkit::replay(input, options).has_peer_gpu_impact_ns());
}

TEST_F(DeviceEvidence, PartialProofKeepsOnlyClosedSlicesWithoutPublishingWholeWindow) {
	activity(1, 30, 50, "cuda_nccl_kernel");
	attest(true, 70);
	auto result = solve(input, budget);
	EXPECT_FALSE(result.has_peer_gpu_impact_ns());
	auto* loss = lookup(result, "exposed_wait_ns");
	ASSERT_NE(loss, nullptr);
	EXPECT_EQ(loss->state(), "PARTIAL");
	EXPECT_EQ(loss->bounds().lower_ns(), 30u);
	EXPECT_FALSE(loss->bounds().has_upper_ns());
	ASSERT_EQ(result.coverage_assessments_size(), 1);
	std::vector<std::pair<int64_t, int64_t>> proved;
	for (const auto& span : result.coverage_assessments(0).intervals())
		if (span.kind() == v1::CoverageAssessment::EXPOSED)
			proved.emplace_back(span.begin_ns(), span.end_ns());
	EXPECT_EQ(proved, (decltype(proved){{20, 30}, {50, 70}}));
}

TEST_F(DeviceEvidence, HeartbeatRejectsImpossibleAgentWatermarks) {
	attest(false);
	auto& e = add("session", 1, 90, "etrace-cupti");
	*e.add_resources() = gpu;
	e.mutable_activity()->set_activity_kind("coverage_heartbeat");
	auto* pulse = e.mutable_activity()->mutable_coverage_heartbeat();
	pulse->set_source("activities");
	pulse->set_epoch(3);
	pulse->set_agent_received(0);
	pulse->set_agent_persisted(1);
	stamp(pulse->mutable_watermark(), 89);
	EXPECT_FALSE(solve(input, budget).has_peer_gpu_impact_ns());
	pulse->set_agent_persisted(0);
	EXPECT_TRUE(solve(input, budget).has_peer_gpu_impact_ns());
}

TEST_F(DeviceEvidence, IndependentClosuresPreserveBothSidesOfConflictingDigest) {
	attest(true, 30);
	stamp(input.mutable_events(4)->mutable_stamp(), 31);
	stamp(input.mutable_events(5)->mutable_device_stall()->mutable_end(), 30);
	auto frame = [&](int seq, int from, int until, bool corrupt) {
		auto first = input.events(3), last = input.events(4), stall = input.events(5);
		first.mutable_id()->set_sequence(seq);
		last.mutable_id()->set_sequence(seq + 1);
		stall.mutable_id()->set_sequence(seq + 2);
		stamp(first.mutable_stamp(), from);
		stamp(last.mutable_stamp(), until + 1);
		stamp(last.mutable_coverage_manifest()->mutable_watermark(), until);
		if (corrupt)
			last.mutable_coverage_manifest()->set_digest(std::string(64, '0'));
		stamp(stall.mutable_stamp(), from);
		stamp(stall.mutable_device_stall()->mutable_end(), until);
		*stall.mutable_device_stall()->mutable_coverage_refs(0) = first.id();
		*stall.mutable_device_stall()->mutable_coverage_refs(1) = last.id();
		for (const auto* event : {&first, &last, &stall})
			*input.add_events() = *event;
		heartbeat("session", 1 + (seq - 1) / 3, "activities", 0, until);
	};
	frame(4, 32, 50, true);
	frame(7, 52, 80, false);
	auto report = solve(input, budget);
	EXPECT_FALSE(report.has_peer_gpu_impact_ns());
	auto* loss = lookup(report, "exposed_wait_ns");
	ASSERT_NE(loss, nullptr) << report.DebugString();
	EXPECT_EQ(loss->state(), "PARTIAL");
	EXPECT_EQ(loss->bounds().lower_ns(), 38u);
	EXPECT_FALSE(loss->bounds().has_upper_ns());
}

TEST_F(DeviceEvidence, LegacyShortWindowStillRequiresDurableHeartbeat) {
	attest(false);
	EXPECT_FALSE(solve(input, budget).has_peer_gpu_impact_ns());
	auto& event = heartbeat("session", 1, "activities", 0, 99);
	event.mutable_activity()->mutable_coverage_heartbeat()->clear_watermark();
	EXPECT_FALSE(solve(input, budget).has_peer_gpu_impact_ns());
}

TEST_F(DeviceEvidence, FirstCompletionCanFollowAnInitialHeartbeat) {
	attest(false);
	heartbeat("session", 1, "activities", 0, 40)
	        .mutable_activity()
	        ->mutable_coverage_heartbeat()
	        ->clear_watermark();
	heartbeat("session", 2, "activities", 0, 99);
	EXPECT_TRUE(solve(input, budget).has_peer_gpu_impact_ns());
	heartbeat("session", 3, "activities", 0, 100)
	        .mutable_activity()
	        ->mutable_coverage_heartbeat()
	        ->clear_watermark();
	EXPECT_FALSE(solve(input, budget).has_peer_gpu_impact_ns());
}

TEST_F(DeviceEvidence, HeartbeatCannotReplaceIndependentSealOrHideLoss) {
	attest(false);
	auto& e = add("session", 1, 90, "etrace-cupti");
	*e.add_resources() = gpu;
	e.mutable_activity()->set_activity_kind("coverage_heartbeat");
	auto* pulse = e.mutable_activity()->mutable_coverage_heartbeat();
	pulse->set_source("activities");
	pulse->set_epoch(3);
	pulse->set_agent_received(0);
	pulse->set_agent_persisted(0);
	stamp(pulse->mutable_watermark(), 89);
	budget.device_sources.front().heartbeat_ttl_ns = 10;
	EXPECT_FALSE(solve(input, budget).has_peer_gpu_impact_ns());
	budget.device_sources.front().heartbeat_ttl_ns = 100;
	EXPECT_TRUE(solve(input, budget).has_peer_gpu_impact_ns());
	pulse->set_dropped(1);
	EXPECT_FALSE(solve(input, budget).has_peer_gpu_impact_ns());
	pulse->set_dropped(0);
	input.mutable_events()->DeleteSubrange(4, 1);
	EXPECT_FALSE(solve(input, budget).has_peer_gpu_impact_ns());
}

TEST_F(DeviceEvidence, MpsRequiresEveryClientCompletionBeforeChargingWholeDevice) {
	attest(false);
	budget.device_sources.push_back({"job", "host", "gpu0", 1, "activities2", 3, "proof2"});
	for (int i = 0; i < 2; ++i) {
		auto& registration = budget.device_sources[i];
		registration.contexts = {22};
		registration.sharing = "mps";
		auto& sync = add("session" + std::to_string(i), 1, 90, "etrace-cupti");
		auto* scope = sync.mutable_execution_scope();
		scope->set_host_boot_id("boot");
		scope->set_host_tgid(11 + i);
		scope->set_namespace_tgid(1);
		scope->set_pid_namespace(101 + i);
		auto* p = scope->mutable_process();
		p->set_kind("process");
		p->set_scope("host");
		p->set_generation(1);
		p->set_opaque_id("boot:" + std::to_string(11 + i));
		sync.mutable_activity()->set_activity_kind("cuda_sync");
		stamp(sync.mutable_activity()->mutable_end(), 99);
		auto* r = sync.add_resources();
		r->set_kind("cuda_context");
		r->set_opaque_id(sync.id().source_instance() + ":22");
		r->set_generation(1);
		r->set_scope("host");
		*scope->mutable_context() = *r;
		for (int j : {3, 4}) {
			auto* marker = input.mutable_events(j);
			if (i) {
				auto copy = *marker;
				marker = input.add_events();
				*marker = copy;
				marker->mutable_id()->set_source_instance(registration.attestor);
			}
			auto* manifest = marker->mutable_coverage_manifest();
			manifest->set_source(registration.source);
			manifest->set_exclusive(false);
			manifest->set_sharing("mps");
			manifest->clear_contexts();
			auto* context = manifest->add_contexts();
			context->set_id(22);
			*context->mutable_completion() = sync.id();
		}
		auto& beat = heartbeat(sync.id().source_instance(), 2, registration.source, 0, 99);
		*beat.mutable_execution_scope() = *scope;
		beat.mutable_execution_scope()->clear_context();
		*beat.mutable_execution_scope()->mutable_physical_device() = gpu;
		*beat.mutable_execution_scope()->mutable_device() = gpu;
	}
	auto report = solve(input, budget);
	EXPECT_EQ(report.peer_gpu_impact_ns(), 60u) << report.DebugString();
	input.mutable_events()->DeleteSubrange(7, 1);
	EXPECT_FALSE(solve(input, budget).has_peer_gpu_impact_ns());
}

TEST_F(DeviceEvidence, DynamicOwnerOnlyInvalidatesItsDemandIntervalAndPinsProcessOnReplay) {
	attest(false);
	auto& cfg = budget.device_sources.front();
	cfg.owner_begin_ns = 10;
	cfg.owner_end_ns = 90;
	cfg.contexts = {22};
	cfg.sharing = "shared";
	cfg.attestor = "owners-" + sha256_hex("inventory") + "." + sha256_hex("boot\n11\n1\n77\n9\nsession");
	auto& sync = add("session", 1, 90, "etrace-cupti");
	auto& scope = *sync.mutable_execution_scope();
	scope.set_host_boot_id("boot");
	scope.set_host_tgid(11);
	scope.set_namespace_tgid(1);
	scope.set_pid_namespace(77);
	auto& process = *scope.mutable_process();
	process.set_generation(9);
	process.set_scope("host");
	process.set_kind("process");
	process.set_opaque_id("boot:11");
	auto& context = *sync.add_resources();
	context.set_generation(1);
	context.set_scope("host");
	context.set_kind("cuda_context");
	context.set_opaque_id("session:22");
	*scope.mutable_context() = context;
	sync.mutable_activity()->set_activity_kind("cuda_sync");
	stamp(sync.mutable_activity()->mutable_end(), 99);
	auto& pulse = add("session", 2, 99, "etrace-cupti");
	*pulse.add_resources() = gpu;
	auto& caller = *pulse.mutable_execution_scope();
	caller = scope;
	caller.clear_context();
	*caller.mutable_device() = gpu;
	*caller.mutable_physical_device() = gpu;
	pulse.mutable_activity()->set_activity_kind("coverage_heartbeat");
	auto& beat = *pulse.mutable_activity()->mutable_coverage_heartbeat();
	beat.set_source(cfg.source);
	beat.set_epoch(cfg.epoch);
	beat.set_agent_received(0);
	beat.set_agent_persisted(0);
	stamp(beat.mutable_watermark(), 99);
	for (int i : {3, 4}) {
		auto& marker = *input.mutable_events(i);
		marker.set_contract_revision(1);
		marker.mutable_id()->set_source_instance(cfg.attestor);
		auto& m = *marker.mutable_coverage_manifest();
		m.set_exclusive(false);
		m.set_sharing("shared");
		auto& r = *m.add_contexts();
		r.set_id(22);
		*r.mutable_completion() = sync.id();
	}
	auto* block = input.mutable_events(5);
	block->mutable_id()->set_source_instance(cfg.attestor);
	for (auto& ref : *block->mutable_device_stall()->mutable_coverage_refs())
		ref.set_source_instance(cfg.attestor);
	EXPECT_EQ(solve(input, budget).peer_gpu_impact_ns(), 60u);
	auto joined = cfg;
	joined.source = "later";
	joined.attestor = "owners-" + sha256_hex("different") + "." + sha256_hex("later");
	joined.owner_begin_ns = 35;
	joined.owner_end_ns = 55;
	budget.device_sources.push_back(joined);
	pin_solver_policy(input, budget);
	seal_snapshot(input, 100);
	SolveBudget replay;
	ASSERT_TRUE(restore_solver_policy(input, replay));
	auto result = solve(input, replay);
	EXPECT_FALSE(result.has_peer_gpu_impact_ns());
	auto* loss = lookup(result, "exposed_wait_ns");
	ASSERT_NE(loss, nullptr);
	EXPECT_EQ(loss->state(), "PARTIAL");
	EXPECT_EQ(loss->bounds().lower_ns(), 40u) << result.DebugString();
	for (auto& e : *input.mutable_events())
		if (e.has_execution_scope())
			e.mutable_execution_scope()->mutable_process()->set_generation(10);
	seal_snapshot(input, 100);
	auto replaced = solve(input, replay);
	ASSERT_EQ(replaced.coverage_assessments_size(), 1);
	EXPECT_EQ(replaced.coverage_assessments(0).state(), "CONFLICT");
}

TEST_F(DeviceEvidence, StartupAndReplayRejectAliasedSourcesAndDuplicateContextIds) {
	attest();
	auto& cfg = budget.device_sources.front();
	EXPECT_GT(cfg.heartbeat_ttl_ns, 0u);
	cfg.heartbeat_ttl_ns = 0;
	EXPECT_FALSE(device_source_error(budget.device_sources).empty());
	cfg.heartbeat_ttl_ns = 20;
	cfg.contexts = {22, 22};
	EXPECT_FALSE(device_source_error(budget.device_sources).empty());
	pin_solver_policy(input, budget);
	seal_snapshot(input, 100);
	SolveBudget restored;
	EXPECT_FALSE(restore_solver_policy(input, restored));
	cfg.contexts = {22};
	auto other = cfg;
	other.host = "remote";
	other.source = cfg.attestor;
	other.attestor = "proof2";
	budget.device_sources.push_back(other);
	EXPECT_FALSE(device_source_error(budget.device_sources).empty());
	pin_solver_policy(input, budget);
	seal_snapshot(input, 100);
	EXPECT_FALSE(restore_solver_policy(input, restored));
}

TEST_F(DeviceEvidence, LocalizedGapKeepsClosedFragmentsAndRejectsMissingTimes) {
	attest();
	auto& event = add("delivery", 1, 90, "etrace-agent");
	auto* gap = event.mutable_gap();
	gap->set_reason("delivery_loss");
	gap->set_affected_source("activities");
	gap->set_first_time_ns(30);
	gap->set_last_time_ns(39);
	auto d = solve(input, budget);
	ASSERT_FALSE(d.has_peer_gpu_impact_ns());
	auto* loss = lookup(d, "exposed_wait_ns");
	ASSERT_NE(loss, nullptr);
	EXPECT_EQ(loss->state(), "PARTIAL");
	EXPECT_EQ(loss->bounds().lower_ns(), 50u) << d.DebugString();
	gap->clear_last_time_ns();
	auto missing = solve(input, budget);
	ASSERT_NE(lookup(missing, "exposed_wait_ns"), nullptr);
	EXPECT_FALSE(lookup(missing, "exposed_wait_ns")->has_bounds());
}

TEST_F(DeviceEvidence, RejectedLifecycleContextInvalidatesLocalizedLossRegardlessOfOrdering) {
	attest();
	auto* gap = add("delivery", 1, 90, "etrace-agent").mutable_gap();
	gap->set_reason("delivery_loss");
	gap->set_affected_source("activities");
	gap->set_first_time_ns(30);
	gap->set_last_time_ns(39);
	auto* anchor = input.add_lifecycle_context();
	anchor->mutable_id()->set_source_instance("activities");
	anchor->mutable_id()->set_sequence(999);
	v1::Diagnosis report;
	Window window(input, budget, report);
	EXPECT_EQ(report.coverage().rejected_events(), 1u);
	EXPECT_TRUE(window.gaps.contains("activities"));
	EXPECT_FALSE(window.localized_gaps.contains("activities"));
}

TEST_F(DeviceEvidence, UnrelatedRejectionConflictAndGapDoNotErasePhysicalOrPartitionEvidence) {
	attest();
	add("foreign", 1, 3, "etrace-cupti").mutable_gap()->set_reason("lost");
	add("invalid", 1, 3, "etrace-cupti").set_schema_version(45);
	add("duplicate", 1, 3, "etrace-cupti").mutable_gap()->set_reason("a");
	add("duplicate", 1, 3, "etrace-cupti").mutable_gap()->set_reason("b");
	auto d = solve(input, budget);
	EXPECT_EQ(d.peer_gpu_impact_ns(), 60u) << d.DebugString();
	ASSERT_GT(d.coverage().sources_with_gaps(), 0u);
	ASSERT_GT(d.coverage().rejected_events(), 0u);
	ASSERT_GT(d.coverage().conflicting_ids(), 0u);
	for (int i : {0, 2})
		input.mutable_events(i)->mutable_collective()->mutable_device()->set_kind("gpu_partition");
	for (int i : {3, 4})
		input.mutable_events(i)->mutable_coverage_manifest()->mutable_scope()->set_kind("gpu_partition");
	auto* block = input.mutable_events(5)->mutable_device_stall();
	block->mutable_device()->set_kind("gpu_partition");
	block->mutable_physical_device()->set_opaque_id("card");
	budget.device_sources.front().physical_device = "card";
	budget.device_sources.front().physical_generation = 1;
	input.mutable_events(6)->mutable_resources(0)->set_kind("gpu_partition");
	auto mig = solve(input, budget);
	EXPECT_EQ(mig.peer_partition_impact_ns(), 60u) << mig.DebugString();
	EXPECT_FALSE(mig.has_peer_gpu_impact_ns());
}

TEST_F(DeviceEvidence, ExpiredPulseIntervalIsLocalAndCountsMustCatchUp) {
	activity(1, 25, 30, "cuda_memcpy");
	attest(false);
	budget.device_sources.front().heartbeat_ttl_ns = 20;
	int seq = 0;
	for (int ns : {20, 40, 65, 85}) {
		auto& event = add("session", ++seq, ns, "etrace-cupti");
		*event.add_resources() = gpu;
		event.mutable_activity()->set_activity_kind("coverage_heartbeat");
		auto* pulse = event.mutable_activity()->mutable_coverage_heartbeat();
		pulse->set_source("activities");
		pulse->set_epoch(3);
		pulse->set_event_count(ns > 30);
		pulse->set_last_seq(ns > 30);
		pulse->set_agent_received(ns > 30);
		pulse->set_agent_persisted(ns == 85);
		stamp(pulse->mutable_watermark(), ns - 1);
	}
	auto d = solve(input, budget);
	auto* loss = lookup(d, "exposed_wait_ns");
	ASSERT_NE(loss, nullptr);
	EXPECT_EQ(loss->state(), "PARTIAL");
	EXPECT_EQ(loss->bounds().lower_ns(), 30u) << d.DebugString();
	EXPECT_FALSE(d.has_peer_gpu_impact_ns());
	budget.device_sources.front().heartbeat_ttl_ns = 30;
	d = solve(input, budget);
	EXPECT_EQ(d.peer_gpu_impact_ns(), 55u);
	ASSERT_NE(lookup(d, "overlapped_copy_ns"), nullptr);
	EXPECT_EQ(lookup(d, "overlapped_copy_ns")->bounds().lower_ns(), 5u);
	auto* last = input.mutable_events(10)->mutable_activity()->mutable_coverage_heartbeat();
	last->set_agent_persisted(0);
	EXPECT_FALSE(solve(input, budget).has_peer_gpu_impact_ns());
	last->set_agent_persisted(1);
	stamp(last->mutable_watermark(), 35);
	EXPECT_FALSE(solve(input, budget).has_peer_gpu_impact_ns());
	stamp(last->mutable_watermark(), 84);
	last->clear_agent_received();
	last->clear_agent_persisted();
	EXPECT_FALSE(solve(input, budget).has_peer_gpu_impact_ns());
}

TEST_F(DeviceEvidence, ComputeOnlyManifestDoesNotCertifyCopyOrExposeWait) {
	activity(1, 30, 40);
	attest();
	for (int i : {4, 5}) {
		auto* m = input.mutable_events(i)->mutable_coverage_manifest();
		m->clear_classes();
		m->add_classes("compute");
	}
	auto d = solve(input, budget);
	EXPECT_FALSE(d.has_peer_gpu_impact_ns());
	EXPECT_FALSE(lookup(d, "overlapped_copy_ns"));
	ASSERT_NE(lookup(d, "overlapped_compute_ns"), nullptr);
	EXPECT_EQ(lookup(d, "overlapped_compute_ns")->bounds().lower_ns(), 10u);
}

TEST_F(DeviceEvidence, DisplayBudgetDoesNotDropMeasuredIntervals) {
	input.set_end_ns(341);
	stamp(input.mutable_events(1)->mutable_stamp(), 330);
	stamp(input.mutable_events(2)->mutable_stamp(), 335);
	for (int i = 0; i < 140; ++i)
		activity(i + 1, 25 + 2 * i, 26 + 2 * i);
	attest(true, 339);
	auto& close = *input.mutable_events(input.events_size() - 3);
	stamp(close.mutable_stamp(), 340);
	stamp(close.mutable_coverage_manifest()->mutable_watermark(), 339);
	stamp(input.mutable_events(input.events_size() - 2)->mutable_device_stall()->mutable_end(), 320);
	auto d = solve(input, budget);
	ASSERT_TRUE(d.has_peer_gpu_impact_ns());
	EXPECT_EQ(d.peer_gpu_impact_ns(), 160u);
	ASSERT_EQ(d.coverage_assessments_size(), 1);
	EXPECT_TRUE(d.coverage_assessments(0).intervals_truncated());
	EXPECT_EQ(d.coverage_assessments(0).intervals_size(), 256);
}

TEST_F(DeviceEvidence, ComputeIsIndependentButOpaqueCommunicationIsNotOperationService) {
	activity(1, 25, 35);
	activity(2, 30, 45, "communication_progress");
	attest();
	input.mutable_events()->DeleteSubrange(input.events_size() - 2, 1);
	auto result = solve(input, budget);
	auto* compute = lookup(result, "overlapped_compute_ns");
	ASSERT_NE(compute, nullptr);
	EXPECT_EQ(compute->bounds().lower_ns(), 10u);
	EXPECT_FALSE(lookup(result, "communication_service_ns"));
	EXPECT_FALSE(result.has_peer_gpu_impact_ns());
}

TEST_F(DeviceEvidence, MaskedIsZeroMissingOrSampledSealUnknown) {
	activity(1, 10, 95);
	attest();
	auto d = solve(input, budget);
	ASSERT_TRUE(d.has_peer_gpu_impact_ns());
	EXPECT_EQ(d.peer_gpu_impact_ns(), 0u);
	input.mutable_events(5)->mutable_coverage_manifest()->set_sampled(true);
	d = solve(input, budget);
	EXPECT_FALSE(d.has_peer_gpu_impact_ns());
	ASSERT_EQ(d.coverage_assessments_size(), 1);
	auto& coverage = d.coverage_assessments(0);
	ASSERT_EQ(coverage.intervals_size(), 2);
	EXPECT_EQ(coverage.intervals(1).kind(), v1::CoverageAssessment::UNVERIFIED);
	input.mutable_events()->DeleteSubrange(5, 1);
	EXPECT_FALSE(solve(input, budget).has_peer_gpu_impact_ns());
}
class NativeNcclEvidence : public DeviceEvidence {
protected:
	void SetUp() override {
		DeviceEvidence::SetUp();
		for (auto& event : *input.mutable_events()) {
			event.set_provider("etrace-nccl");
			event.set_contract_revision(1);
			auto* c = event.mutable_collective();
			c->set_rank_space(v1::RANK_LOCAL);
			c->set_sequence_namespace("nccl_v5:AllReduce");
			c->mutable_operation()->set_name("AllReduce");
			c->set_phase_origin("nccl_proxy_callback");
			stamp(event.mutable_stamp(), 50);
			event.mutable_stamp()->set_domain("unix_proxy");
			event.mutable_stamp()->set_uncertainty_ns(46);
		}
		for (int i = 0; i < 2; ++i)
			seal_rank(i);
		auto& block = add("proof0", 3, 10, "etrace-device-coverage");
		block.set_contract_revision(1);
		block.set_capture_ref("nccl-wait-v1:" + sha256_hex("observation"));
		auto& stall = *block.mutable_device_stall();
		*stall.mutable_device() = gpu;
		*stall.mutable_physical_device() = gpu;
		*stall.mutable_upstream_phase() = input.events(1).id();
		*stall.mutable_blocked_phase() = input.target();
		stall.set_evidence_version(1);
		stall.set_interval_kind(v1::DeviceStall::PROTOCOL_BLOCKED);
		stamp(stall.mutable_end(), 90);
		for (auto seq : {1, 2}) {
			auto* ref = stall.add_coverage_refs();
			ref->set_source_instance("proof0");
			ref->set_sequence(seq);
		}
		for (auto index : {1, 2, 0})
			*stall.add_blocker_refs() = input.events(index).id();
		for (const auto& id : kernels)
			*stall.add_blocker_refs() = id;
		for (const auto& event : input.events())
			ASSERT_TRUE(valid(event)) << event.id().DebugString();
	}
	std::vector<v1::EventId> kernels;
	void attest_channels(std::string mask = "8000000000000002") {
		auto& done = *input.mutable_events(2);
		auto& marker = *done.add_resources();
		marker.set_kind("nccl_kernel_channels");
		marker.set_generation(done.collective().membership_epoch());
		marker.set_scope(done.host_id());
		marker.set_opaque_id("v1:" + mask);
		input.mutable_events(input.events_size() - 1)
		        ->set_capture_ref("nccl-wait-v2:" + mask + ":" + sha256_hex("observation"));
	}
	void seal_rank(int i) {
		auto& ready = *input.mutable_events(i);
		const auto device = ready.collective().device();
		const auto host = ready.host_id();
		const auto suffix = std::to_string(i);
		const auto source = "activities" + suffix, session = "session" + suffix, attestor = "proof" + suffix;
		budget.device_sources.push_back({"job", host, "gpu0", 1, source, 3, attestor});
		budget.device_sources.back().contexts = {22};
		auto& scope = *ready.mutable_execution_scope();
		scope.set_host_boot_id("boot");
		scope.set_host_tgid(11);
		scope.set_namespace_tgid(1);
		scope.set_pid_namespace(77);
		auto& proc = *scope.mutable_process();
		proc.set_kind("process");
		proc.set_scope(host);
		proc.set_opaque_id("boot:11");
		proc.set_generation(9);
		*scope.mutable_device() = device;
		if (!i)
			*input.mutable_events(2)->mutable_execution_scope() = scope;
		auto& token = *ready.add_resources();
		token.set_kind("cuda_external");
		token.set_generation(1);
		token.set_scope(host);
		token.set_opaque_id("101");
		auto& sync = add(session, 1, 96, "etrace-cupti");
		sync.set_host_id(host);
		sync.mutable_activity()->set_activity_kind("cuda_sync");
		stamp(sync.mutable_activity()->mutable_end(), 99);
		auto& context = *sync.add_resources();
		context.set_kind("cuda_context");
		context.set_scope(host);
		context.set_opaque_id(session + ":22");
		context.set_generation(1);
		*sync.mutable_execution_scope() = scope;
		sync.mutable_execution_scope()->clear_device();
		*sync.mutable_execution_scope()->mutable_context() = context;
		std::string records;
		int count = i ? 1 : 2;
		for (int j = 0; j < count; ++j) {
			auto& work = add(source, j + 1, j ? 25 : (i ? 90 : 10), "etrace-cupti");
			work.set_host_id(host);
			*work.add_resources() = device;
			*work.add_resources() = context;
			*work.mutable_execution_scope() = sync.execution_scope();
			*work.mutable_execution_scope()->mutable_device() = device;
			*work.mutable_execution_scope()->mutable_physical_device() = device;
			work.mutable_activity()->set_activity_kind(j ? "cuda_kernel" : "cuda_nccl_kernel");
			stamp(work.mutable_activity()->mutable_end(), j ? 35 : 95);
			if (!j) {
				*work.add_resources() = token;
				kernels.push_back(work.id());
			}
			records += activity_record(work);
		}
		auto& beat = heartbeat(session, 2, source, count, 99);
		beat.set_host_id(host);
		*beat.mutable_resources(0) = device;
		*beat.mutable_execution_scope() = scope;
		*beat.mutable_execution_scope()->mutable_physical_device() = device;
		for (auto seq : {1, 2}) {
			auto& e = add(attestor, seq, seq == 1 ? 1 : 100, "etrace-device-coverage");
			e.set_host_id(host);
			auto& m = *e.mutable_coverage_manifest();
			m.set_source(source);
			m.set_epoch(3);
			m.set_exclusive(true);
			*m.mutable_scope() = device;
			for (auto name : {"compute", "copy", "communication"})
				m.add_classes(name);
			m.set_first_seq(1);
			auto* ctx = m.add_contexts();
			ctx->set_id(22);
			*ctx->mutable_completion() = sync.id();
			m.set_close_kind(seq == 1 ? v1::CoverageManifest::OPEN
			                          : v1::CoverageManifest::NATURAL_COMPLETION);
			if (seq == 2) {
				m.set_last_seq(count);
				m.set_event_count(count);
				m.set_digest(sha256_hex(records));
				stamp(m.mutable_watermark(), 99);
			}
		}
	}
};

TEST_F(NativeNcclEvidence, BindsSparseChannelIdsIncludingTheHighestBit) {
	attest_channels();
	const auto result = solve(input, budget);
	ASSERT_TRUE(result.has_peer_gpu_impact_ns()) << result.DebugString();
	EXPECT_EQ(result.peer_gpu_impact_ns(), 70u);
}

TEST_F(NativeNcclEvidence, OnePinnedObservationCannotCertifyTwoDifferentIntervals) {
	attest_channels();
	const int left = input.events_size() - 1;
	auto right = input.events(left);
	right.mutable_id()->set_sequence(4);
	*input.add_events() = right;
	EXPECT_EQ(solve(input, budget).peer_gpu_impact_ns(), 70u);

	stamp(input.mutable_events(left)->mutable_device_stall()->mutable_end(), 40);
	stamp(input.mutable_events(left + 1)->mutable_stamp(), 40);
	const auto conflict = solve(input, budget);
	EXPECT_FALSE(conflict.has_peer_gpu_impact_ns());
	EXPECT_FALSE(conflict.has_peer_gpu_impact_upper_ns());
	ASSERT_EQ(conflict.coverage_assessments_size(), 1);
	EXPECT_EQ(conflict.coverage_assessments(0).state(), "CONFLICT");

	input.mutable_events(left + 1)->set_capture_ref("nccl-wait-v2:8000000000000002:" + sha256_hex("right"));
	const auto separate = solve(input, budget);
	EXPECT_EQ(separate.peer_gpu_impact_ns(), 70u);
	EXPECT_EQ(separate.peer_gpu_impact_upper_ns(), 70u);
}

TEST_F(NativeNcclEvidence, RejectsMissingAmbiguousOrDowngradedChannelProof) {
	const auto legacy = input.events(input.events_size() - 1).capture_ref();
	attest_channels();
	for (int fault = 0; fault < 9; ++fault) {
		auto copy = input;
		auto& done = *copy.mutable_events(2);
		auto& marker = *done.mutable_resources(done.resources_size() - 1);
		auto& obs = *copy.mutable_events(copy.events_size() - 1);
		switch (fault) {
			case 0:
				done.mutable_resources()->RemoveLast();
				break;
			case 1:
				*done.add_resources() = marker;
				break;
			case 2:
				marker.set_opaque_id("v1:8000000000000001");
				break;
			case 3:
				marker.set_scope("remote");
				break;
			case 4:
				marker.set_generation(2);
				break;
			case 5:
				marker.set_partial(true);
				break;
			case 6:
				obs.set_capture_ref(legacy);
				break;
			case 7:
				obs.mutable_capture_ref()->pop_back();
				break;
			case 8:
				obs.mutable_capture_ref()->at(29) = '-';
				break;
		}
		EXPECT_FALSE(solve(copy, budget).has_peer_gpu_impact_ns()) << fault;
	}
}

TEST_F(NativeNcclEvidence, RejectsMatchingButNoncanonicalOrEmptyChannelSets) {
	const auto original = input;
	for (const auto* mask : {"0000000000000000", "800000000000000A", "1", "ffffffffffffffff0", ""}) {
		input = original;
		attest_channels(mask);
		EXPECT_FALSE(solve(input, budget).has_peer_gpu_impact_ns()) << mask;
	}
}

TEST_F(NativeNcclEvidence, IntersectsSealedDeviceTimeAndMasksIndependentCompute) {
	const auto d = solve(input, budget);
	ASSERT_TRUE(d.has_peer_gpu_impact_ns()) << d.DebugString();
	EXPECT_EQ(d.peer_gpu_impact_ns(), 70u);
	EXPECT_EQ(d.peer_gpu_impact_upper_ns(), 70u);
	for (const auto& id : kernels)
		EXPECT_TRUE(std::ranges::any_of(d.coverage_assessments(0).evidence_refs(),
		                                [&](const auto& ref) { return key(ref) == key(id); }));
}

TEST_F(NativeNcclEvidence, MissingOrAmbiguousRemoteEvidenceNeverCertifiesAnInterval) {
	for (int fault = 0; fault < 12; ++fault) {
		auto copy = input;
		auto& obs = *copy.mutable_events(copy.events_size() - 1);
		auto& remote = *copy.mutable_events(1);
		switch (fault) {
			case 0:
				obs.clear_capture_ref();
				break;
			case 1:
				obs.mutable_device_stall()->mutable_blocker_refs(4)->set_sequence(2);
				break;
			case 2:
				remote.mutable_execution_scope()->mutable_process()->set_generation(11);
				break;
			case 3:
				remote.mutable_resources(1)->set_opaque_id("other");
				break;
			case 4:
				copy.mutable_events()->RemoveLast();
				break;
			case 5:
				copy.mutable_events()->DeleteSubrange(copy.events_size() - 2, 1);
				break;
			case 6:
				obs.mutable_stamp()->set_normalized_ns(12);
				obs.mutable_stamp()->set_raw_ns(12);
				break;
			case 7:
				remote.mutable_collective()->set_attempt(2);
				break;
			case 8:
				*remote.add_resources() = remote.resources(1);
				break;
			case 9:
				obs.set_capture_ref("nccl-wait-v1:" + std::string(64, 'X'));
				break;
			case 10:
				remote.mutable_stamp()->set_uncertainty_ns(2);
				break;
			case 11:
				obs.mutable_device_stall()->mutable_blocker_refs(2)->set_sequence(2);
				break;
		}
		EXPECT_FALSE(solve(copy, budget).has_peer_gpu_impact_ns()) << fault;
	}
}

TEST_F(NativeNcclEvidence, DuplicateDeliveryIsIdempotentButConflictingIdentityIsRejected) {
	const auto proof = input.events(input.events_size() - 1);
	*input.add_events() = proof;
	const auto result = solve(input, budget);
	EXPECT_EQ(result.peer_gpu_impact_ns(), 70u);
	EXPECT_EQ(result.coverage().duplicate_events(), 1u);
	input.mutable_events(input.events_size() - 1)->set_capture_ref("nccl-wait-v1:" + sha256_hex("changed"));
	EXPECT_FALSE(solve(input, budget).has_peer_gpu_impact_ns());
}

TEST_F(NativeNcclEvidence, AConcurrentUnresolvedKernelSurvivesTheLocalWitness) {
	auto& second = *input.mutable_events(5);
	ASSERT_EQ(second.activity().activity_kind(), "cuda_kernel");
	second.mutable_activity()->set_activity_kind("cuda_nccl_kernel");
	auto* manifest = input.mutable_events(8)->mutable_coverage_manifest();
	manifest->set_digest(sha256_hex(activity_record(input.events(4)) + activity_record(second)));
	const auto result = solve(input, budget);
	EXPECT_FALSE(result.has_peer_gpu_impact_ns());
	ASSERT_EQ(result.coverage_assessments_size(), 1);
	const auto& assessment = result.coverage_assessments(0);
	EXPECT_EQ(assessment.state(), "PARTIAL");
	EXPECT_TRUE(std::ranges::any_of(assessment.intervals(), [](const auto& span) {
		return span.kind() == v1::CoverageAssessment::UNVERIFIED && span.begin_ns() == 25 &&
		       span.end_ns() == 35;
	}));
}

TEST_F(DeviceEvidence, MissingTailMalformedCountOrUnclassifiedKernelCannotProveLoss) {
	activity(1, 10, 95, "cuda_nccl_kernel");
	attest();
	EXPECT_FALSE(solve(input, budget).has_peer_gpu_impact_ns());
	input.mutable_events(3)->mutable_activity()->set_activity_kind("cuda_kernel");
	EXPECT_FALSE(solve(input, budget).has_peer_gpu_impact_ns());
	input.mutable_events()->DeleteSubrange(3, 1);
	EXPECT_FALSE(solve(input, budget).has_peer_gpu_impact_ns());
}
TEST_F(DeviceEvidence, EmptyStreamNeedsExplicitClosureAndClockContradictionsAreIsolated) {
	attest();
	auto d = solve(input, budget);
	ASSERT_TRUE(d.has_peer_gpu_impact_ns());
	EXPECT_EQ(d.peer_gpu_impact_ns(), 60u);
	stamp(input.mutable_events(1)->mutable_stamp(), 99);
	d = solve(input, budget);
	EXPECT_FALSE(d.has_peer_gpu_impact_ns());
	ASSERT_FALSE(d.coverage_assessments().empty());
	EXPECT_EQ(d.coverage_assessments(0).state(), "CONFLICT");
}
}  // namespace
}  // namespace etrace::causality
