#include <gtest/gtest.h>

#include "process_scope_fixture.h"

#include <algorithm>
#include <string>

#include "agent/source/fact_pipeline.h"
#include "agent/source/gpu/cuda_semantics.h"
#include "agent/source/linux/decoder.h"
#include "agent/source/process_scope.h"
#include "causality/engine.h"

namespace etrace {
namespace {

namespace v1 = causality::v1;

class SolverSources : public ::testing::Test {
protected:
	agent::FactPipeline pipeline{{.host_id = "node", .job_id = "attempt", .clock_error_ns = 2}};
	etrace::testing::ProcessScopeFixture proc;
	agent::linux_source::Decoder decoder{{.host_id = "node", .job_id = "attempt", .proc_root = proc.root.path()},
	                                     pipeline};
	v1::WindowInput input;

	void SetUp() override {
		input.set_job_id("attempt");
		input.set_tenant("tenant");
		input.set_end_ns(2000);
		input.set_revision(1);
		pipeline.add_clock_sample("monotonic", {.provider_ns = 10, .host_ns = 1010});
		pipeline.add_clock_sample("monotonic", {.provider_ns = 20, .host_ns = 1020});
	}

	void feed(unsigned kind, uint64_t ts, uint32_t tid = 21, uint64_t object = 0) {
		decoder.consume({.ts = ts, .start = 500000000, .object = object, .tgid = 20, .tid = tid, .kind = kind});
	}

	void arrive(uint64_t at, uint32_t tid = 21) {
		v1::Event arrival;
		arrival.set_schema_version(1);
		arrival.mutable_id()->set_source_instance("sdk");
		arrival.set_provider("etrace-pytorch");
		auto* stamp = arrival.mutable_stamp();
		stamp->set_domain("unix");
		stamp->set_raw_ns(at);
		stamp->set_normalized_ns(at);
		stamp->set_uncertainty_ns(2);
		stamp->set_calibration_epoch(1);
		auto* thread = arrival.mutable_actor();
		thread->set_kind("thread");
		thread->set_scope("node");
		thread->set_opaque_id("20:" + std::to_string(tid));
		thread->set_generation(500000000);
		auto* group = arrival.add_resources();
		group->set_kind("collective_group");
		group->set_opaque_id("train");
		group->set_scope("attempt");
		group->set_generation(1);
		auto* c = arrival.mutable_collective();
		c->set_group_uuid("train");
		c->set_membership_epoch(1);
		c->set_sequence_namespace("torch_pg");
		c->add_members(0);
		c->add_members(1);
		c->set_phase(v1::HOST_ARRIVAL);
		c->mutable_operation()->set_name("all_reduce");
		c->mutable_operation()->set_dtype("float32");
		c->mutable_operation()->set_count(64);
		arrival.set_host_id("node");
		agent::HostScopes scopes(proc.root.path());
		ASSERT_TRUE(scopes.bind(arrival));
		ASSERT_TRUE(pipeline.emit(std::move(arrival)).ok());
		ASSERT_TRUE(pipeline.flush({}).ok());
		for (const auto& batch : pipeline.drain_batches(2000)) {
			for (const auto& e : batch.events()) {
				*input.add_events() = e;
				if (e.has_collective()) {
					*input.mutable_target() = e.id();
				}
			}
		}
	}

	static bool linked(const v1::Diagnosis& report, v1::Relation rel, v1::EvidenceGrade grade) {
		return std::ranges::any_of(report.edges(), [&](const auto& edge) {
			return edge.relation() == rel && edge.grade() == grade;
		});
	}
};

TEST_F(SolverSources, SchedulerFactsFeedFrameworkArrivalWithClockError) {
	feed(LS_IN, 100);
	feed(LS_SLEEP, 150);
	feed(LS_WAKING, 180);
	feed(LS_WAKE, 200);
	feed(LS_IN, 230);
	arrive(1240);
	auto report = causality::solve(input);
	EXPECT_EQ(report.status(), "PARTIAL");
	EXPECT_TRUE(linked(report, v1::THREAD_ORDER, v1::SEMANTIC));
	EXPECT_TRUE(linked(report, v1::SCHED_WAKE, v1::SEMANTIC));
	EXPECT_EQ(report.thread_blocked_ns(), 50u);
	ASSERT_EQ(report.root_candidates_size(), 1);
	auto root = std::ranges::find_if(report.nodes(), [&](const auto& node) {
		return causality::key(node.event()) == causality::key(report.root_candidates(0));
	});
	ASSERT_NE(root, report.nodes().end());
	EXPECT_EQ(root->operation(), "CPU_RUNNABLE");
	EXPECT_EQ(report.critical_path().duration().lower_ns(), 26u);
	EXPECT_FALSE(report.has_peer_gpu_impact_ns());
}

TEST_F(SolverSources, HostArrivalUsesLocalMonotonicOrderAcrossClockFits) {
	feed(LS_IN, 100);
	feed(LS_SLEEP, 150);
	feed(LS_WAKE, 200);
	feed(LS_IN, 230);
	feed(LS_SLEEP, 242);
	arrive(1243);
	for (auto& event : *input.mutable_events()) {
		if (!event.has_collective())
			continue;
		auto* stamp = event.mutable_stamp();
		stamp->set_domain("monotonic");
		stamp->set_raw_ns(240);
		stamp->set_uncertainty_ns(4);
	}
	auto report = causality::solve(input);
	EXPECT_TRUE(linked(report, v1::THREAD_ORDER, v1::SEMANTIC));
	EXPECT_FALSE(linked(report, v1::THREAD_ORDER, v1::CONFLICT));
	EXPECT_TRUE(linked(report, v1::SCHED_WAKE, v1::SEMANTIC));
	for (auto& event : *input.mutable_events())
		if (event.has_collective())
			event.mutable_stamp()->set_calibration_epoch(2);
	report = causality::solve(input);
	EXPECT_FALSE(linked(report, v1::THREAD_ORDER, v1::SEMANTIC));
}

TEST_F(SolverSources, ShortRunnableDelaySurvivesAsAnUnquantifiedCandidate) {
	feed(LS_IN, 100);
	feed(LS_SLEEP, 150);
	feed(LS_WAKING, 180);
	feed(LS_WAKE, 200);
	feed(LS_IN, 201);
	arrive(1240);
	auto report = causality::solve(input);
	ASSERT_EQ(report.root_candidates_size(), 1);
	EXPECT_EQ(report.critical_path().duration().lower_ns(), 0u);
	EXPECT_FALSE(report.has_critical_path_delay_ns());
	EXPECT_EQ(report.status(), "PARTIAL");
	EXPECT_EQ(report.thread_blocked_ns(), 50u);
	EXPECT_FALSE(report.has_peer_gpu_impact_ns());
}

TEST_F(SolverSources, OverlappingClockErrorCannotProveCrossDomainThreadOrder) {
	feed(LS_IN, 100);
	feed(LS_PREEMPT, 120);
	feed(LS_IN, 200);
	arrive(1201);
	const auto report = causality::solve(input);
	EXPECT_TRUE(linked(report, v1::THREAD_ORDER, v1::OBSERVED));
	EXPECT_FALSE(linked(report, v1::THREAD_ORDER, v1::SEMANTIC));
}

TEST_F(SolverSources, MutexWaitAndItsAcquireAreOneHandoff) {
	feed(LS_INIT, 10, 21, 3456);
	feed(LS_INIT_END, 11);
	feed(LS_LOCK, 12, 21, 3456);
	feed(LS_LOCK_END, 14);
	feed(LS_LOCK, 20, 22, 3456);
	feed(LS_UNLOCK, 30, 21, 3456);
	feed(LS_UNLOCK_END, 31);
	feed(LS_LOCK_END, 32, 22);
	arrive(1050, 22);
	const auto report = causality::solve(input);
	EXPECT_TRUE(linked(report, v1::THREAD_ORDER, v1::SEMANTIC));
	EXPECT_TRUE(linked(report, v1::LOCK_RELEASE, v1::SEMANTIC));
	EXPECT_FALSE(report.has_thread_blocked_ns());
}

TEST_F(SolverSources, RecordedCudaPrefixSurvivesReorderingAndHostGateOverlap) {
	agent::gpu::CudaSemanticsSource source(true);
	ASSERT_TRUE(source.start({.host_id = "node", .job_id = "attempt"}, pipeline).ok());
	const agent::gpu::StreamKey producer{1, 7}, consumer{1, 9};
	ASSERT_TRUE(source.record_launch(producer, 1, 30, 60).ok());
	ASSERT_TRUE(source.record_event(producer, 5, 34, 64).status.ok());
	ASSERT_TRUE(source.record_stream_wait_event(consumer, 5, 40).ok());
	ASSERT_TRUE(source.record_launch(consumer, 2, 80, 110).ok());
	source.stop();
	ASSERT_TRUE(pipeline.flush({}).ok());
	for (const auto& batch : pipeline.drain_batches(2000)) {
		for (const auto& event : batch.events()) {
			*input.add_events() = event;
			if (event.activity().correlation_id() == 2) {
				*input.mutable_target() = event.id();
			}
		}
	}
	auto report = causality::solve(input);
	EXPECT_TRUE(linked(report, v1::CUDA_STREAM_ORDER, v1::SEMANTIC));
	EXPECT_TRUE(linked(report, v1::CUDA_EVENT_RECORD, v1::SEMANTIC));
	EXPECT_EQ(report.critical_path().duration().lower_ns(), 52u);
	EXPECT_EQ(report.evidence_refs_size(), 4);
}

}  // namespace
}  // namespace etrace
