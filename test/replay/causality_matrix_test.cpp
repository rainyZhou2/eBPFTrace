#include <gtest/gtest.h>

#include <chrono>
#include <map>
#include <nlohmann/json.hpp>
#include <string>

#include "agent/policy/control_loop.h"
#include "agent/source/fact_pipeline.h"
#include "agent/source/gpu/cuda_semantics.h"
#include "agent/source/synchronization/futex_lock.h"
#include "analysis/counterfactual.h"
#include "causality/engine.h"
#include "causality/interval_bounds.h"
#include "causality/resource_graph.h"
#include "core/causality/clock.h"
#include "graph_worker/k8s_lease.h"

namespace etrace {
namespace {

using namespace std::chrono_literals;

causality::v1::Event make_base(const std::string& src, uint64_t seq, int64_t ts_ns) {
	causality::v1::Event ev;
	ev.mutable_id()->set_source_instance(src);
	ev.mutable_id()->set_sequence(seq);
	ev.set_schema_version(1);
	ev.set_host_id("host-1");
	ev.set_job_id("job-1");
	ev.set_provider("test");
	ev.mutable_stamp()->set_domain("monotonic");
	ev.mutable_stamp()->set_raw_ns(static_cast<uint64_t>(ts_ns));
	ev.mutable_stamp()->set_normalized_ns(ts_ns);
	ev.mutable_stamp()->set_uncertainty_ns(0);
	ev.mutable_stamp()->set_calibration_epoch(1);
	return ev;
}

TEST(SpecMatrixL01, PthreadMutexReleaseAcquireSemanticEdge) {
	causality::v1::WindowInput input;
	input.set_tenant("t");
	input.set_job_id("job-1");
	input.set_begin_ns(0);
	input.set_end_ns(10000);
	input.set_revision(1);

	causality::v1::Identity lock;
	lock.set_kind("lock");
	lock.set_opaque_id("mtx-1");
	lock.set_generation(1);
	lock.set_scope("host-1");

	causality::v1::Identity th1;
	th1.set_kind("thread");
	th1.set_opaque_id("100:1");
	th1.set_generation(10);
	th1.set_scope("host-1");

	causality::v1::Identity th2;
	th2.set_kind("thread");
	th2.set_opaque_id("100:2");
	th2.set_generation(20);
	th2.set_scope("host-1");

	auto* rel = input.add_events();
	*rel = make_base("sync", 1, 1000);
	*rel->mutable_actor() = th1;
	*rel->add_resources() = lock;
	rel->mutable_synchronization()->set_action(causality::v1::Synchronization::RELEASE);
	rel->mutable_synchronization()->set_outcome(causality::v1::SATISFIED);
	rel->mutable_synchronization()->set_matched_operation("op-1");

	auto* acq = input.add_events();
	*acq = make_base("sync", 2, 1200);
	*acq->mutable_actor() = th2;
	*acq->add_resources() = lock;
	acq->mutable_synchronization()->set_action(causality::v1::Synchronization::ACQUIRE);
	acq->mutable_synchronization()->set_outcome(causality::v1::SATISFIED);
	acq->mutable_synchronization()->set_matched_operation("op-1");
	auto* dep = acq->add_dependencies();
	*dep->mutable_prerequisite() = rel->id();
	dep->set_relation(causality::v1::LOCK_RELEASE);
	*dep->mutable_resource() = lock;

	*input.mutable_target() = acq->id();
	auto diag = causality::solve(input);
	ASSERT_EQ(diag.edges_size(), 1);
	EXPECT_EQ(diag.edges(0).grade(), causality::v1::SEMANTIC);
}

TEST(SpecMatrixL02, OverlappingTimerDoesNotForgeLockOwnership) {
	causality::v1::WindowInput input;
	input.set_tenant("t");
	input.set_job_id("job-1");
	input.set_begin_ns(0);
	input.set_end_ns(10000);
	input.set_revision(1);

	causality::v1::Identity lock;
	lock.set_kind("lock");
	lock.set_opaque_id("mtx-1");
	lock.set_generation(1);
	lock.set_scope("host-1");

	auto* timer_ev = input.add_events();
	*timer_ev = make_base("sched", 1, 1000);
	timer_ev->mutable_actor()->set_kind("thread");
	timer_ev->mutable_actor()->set_opaque_id("100:9");
	timer_ev->mutable_actor()->set_generation(9);
	timer_ev->mutable_actor()->set_scope("host-1");
	timer_ev->mutable_execution()->set_kind(causality::v1::CPU_EXECUTION);
	*timer_ev->mutable_execution()->mutable_end() = timer_ev->stamp();
	timer_ev->mutable_execution()->mutable_end()->set_raw_ns(1200);
	timer_ev->mutable_execution()->mutable_end()->set_normalized_ns(1200);

	auto* waiter = input.add_events();
	*waiter = make_base("sync", 2, 1100);
	waiter->mutable_actor()->set_kind("thread");
	waiter->mutable_actor()->set_opaque_id("100:2");
	waiter->mutable_actor()->set_generation(2);
	waiter->mutable_actor()->set_scope("host-1");
	*waiter->add_resources() = lock;
	waiter->mutable_wait()->set_wait_id("w-timer");
	waiter->mutable_wait()->set_mode(causality::v1::ALL);
	*waiter->mutable_wait()->add_prerequisites() = lock;
	waiter->mutable_wait()->set_outcome(causality::v1::SATISFIED);
	waiter->mutable_wait()->set_completion_relation(causality::v1::LOCK_RELEASE);
	*waiter->mutable_wait()->mutable_end() = waiter->stamp();
	waiter->mutable_wait()->mutable_end()->set_raw_ns(1500);
	waiter->mutable_wait()->mutable_end()->set_normalized_ns(1500);
	auto* dep = waiter->add_dependencies();
	*dep->mutable_prerequisite() = timer_ev->id();
	dep->set_relation(causality::v1::LOCK_RELEASE);
	*dep->mutable_resource() = lock;

	*input.mutable_target() = waiter->id();
	auto diag = causality::solve(input);
	ASSERT_EQ(diag.edges_size(), 1);
	EXPECT_NE(diag.edges(0).grade(), causality::v1::SEMANTIC);
}

TEST(SpecMatrixG03, CudaPtdsAndNonBlockingStreamsRespectBarrierIsolation) {
	agent::FactPipeline pipeline({.host_id = "host-1", .job_id = "job-1"});
	agent::gpu::CudaSemanticsSource cuda(true);
	ASSERT_TRUE(cuda.start({.host_id = "host-1", .job_id = "job-1"}, pipeline).ok());

	agent::gpu::StreamKey s_block{.context_id = 1, .stream_handle = 10, .kind = agent::gpu::StreamKind::blocking};
	agent::gpu::StreamKey s_noblock{
	        .context_id = 1, .stream_handle = 20, .kind = agent::gpu::StreamKind::non_blocking};
	agent::gpu::StreamKey s_ptds{
	        .context_id = 1, .stream_handle = 30, .thread_tid = 7, .kind = agent::gpu::StreamKind::ptds};

	ASSERT_TRUE(cuda.record_launch(s_block, 1, 100, 200).ok());
	ASSERT_TRUE(cuda.record_launch(s_noblock, 2, 100, 200).ok());
	ASSERT_TRUE(cuda.record_launch(s_ptds, 3, 100, 200).ok());

	auto targets = cuda.legacy_barrier_targets(1);
	ASSERT_EQ(targets.size(), 1u);
	EXPECT_EQ(targets[0], 10u);
}

TEST(SpecMatrixF01, ClockJumpBumpsEpochAndReorderOverflowEmitsGap) {
	causality::ClockCalibrator cal;
	cal.add_sample("cuda", {.provider_ns = 1000, .host_ns = 2000});
	cal.add_sample("cuda", {.provider_ns = 2000, .host_ns = 3000});
	EXPECT_EQ(cal.calibration("cuda").epoch, 1u);

	cal.add_sample("cuda", {.provider_ns = 500, .host_ns = 4000});  // clock jump
	EXPECT_EQ(cal.calibration("cuda").epoch, 2u);

	agent::FactPipeline pipeline({
	        .host_id = "host-1",
	        .job_id = "job-1",
	        .reorder_window_ns = 10,
	        .max_buffered_events = 1,
	});
	auto first = make_base("s1", 1, 100);
	auto second = make_base("s1", 2, 105);
	EXPECT_FALSE(pipeline.emit(first).ok());
	first.mutable_transition()->set_next(causality::v1::RUNNING);
	second.mutable_transition()->set_next(causality::v1::BLOCKED);
	EXPECT_TRUE(pipeline.emit(first).ok());
	EXPECT_FALSE(pipeline.emit(second).ok());
	EXPECT_EQ(pipeline.dropped_count(), 1u);

	auto batches = pipeline.drain_batches(1000);
	ASSERT_EQ(batches.size(), 1u);
	bool has_gap = false;
	ASSERT_EQ(batches[0].events_size(), 2);
	for (const auto& ev : batches[0].events()) {
		EXPECT_TRUE(causality::valid(ev));
		if (ev.has_gap()) {
			EXPECT_EQ(ev.gap().first_missing(), 2u);
			EXPECT_EQ(ev.gap().last_missing(), 2u);
			has_gap = true;
		}
	}
	EXPECT_TRUE(has_gap);
}

TEST(SpecMatrixF02, K8sLeaseCoordinatorEnforcesOptimisticCas) {
	struct FakeHttp final : public causality::LeaseHttpClient {
		std::map<std::string, std::string> store;
		causality::HttpResponse get(const std::string& path) override {
			auto it = store.find(path);
			return it == store.end() ? causality::HttpResponse{404, ""}
			                         : causality::HttpResponse{200, it->second};
		}
		causality::HttpResponse post(const std::string& path, const std::string& body) override {
			auto created = nlohmann::json::parse(body);
			created["metadata"]["uid"] = "lease-uid";
			created["metadata"]["resourceVersion"] = "1";
			store[path + "/" + created["metadata"]["name"].get<std::string>()] = created.dump();
			return {201, created.dump()};
		}
		causality::HttpResponse put(const std::string& path, const std::string& body) override {
			store[path] = body;
			return {200, body};
		}
	} http;

	causality::K8sLeaseCoordinator coord(http, "etrace-system");
	auto lease = coord.acquire("tenant:job:0:100", "worker-1", 30s);
	ASSERT_TRUE(lease.has_value());
	EXPECT_TRUE(coord.valid(*lease));
	EXPECT_EQ(lease->holder_id, "worker-1");
	EXPECT_GE(lease->fencing_token, 1u);
}

TEST(SpecMatrixC01, ResourceConstrainedDiscreteEventSimulationAndCalibration) {
	std::vector<causality::SimTask> tasks{
	        {.duration_ns = 10, .resource_pool = "", .priority = 1, .prerequisites = {1, 2}},
	        {.duration_ns = 40, .resource_pool = "gpu0", .priority = 1, .prerequisites = {}},
	        {.duration_ns = 30, .resource_pool = "gpu0", .priority = 1, .prerequisites = {}},
	};
	std::vector<causality::ResourcePoolSpec> pools{{.name = "gpu0", .capacity = 1}};

	// Serialized on single GPU0: 40 + 30 = 70, plus target 10 = 80.
	auto base = causality::simulate_discrete_events(tasks, pools, 0);
	ASSERT_TRUE(base.valid);
	EXPECT_EQ(base.makespan_ns, 80u);

	EXPECT_TRUE(causality::validate_baseline_calibration(
	        base.makespan_ns, {.calibrated = true, .max_relative_error = 0.05, .observed_baseline_ns = 82}));
	EXPECT_FALSE(causality::validate_baseline_calibration(
	        base.makespan_ns, {.calibrated = true, .max_relative_error = 0.05, .observed_baseline_ns = 120}));

	auto reduced = causality::simulate_discrete_events(tasks, pools, 0, {{1, 20}});
	ASSERT_TRUE(reduced.valid);
	EXPECT_EQ(reduced.makespan_ns, 60u);
}

TEST(ResourceGraphCycle, DetectsWaitForCycleSeparatelyFromDag) {
	causality::v1::WindowInput input;
	input.set_tenant("t");
	input.set_job_id("job-1");
	input.set_begin_ns(0);
	input.set_end_ns(10000);
	input.set_revision(1);

	causality::v1::Identity t1, t2, m1, m2;
	t1.set_kind("thread");
	t1.set_opaque_id("1:1");
	t1.set_generation(1);
	t1.set_scope("host-1");
	t2.set_kind("thread");
	t2.set_opaque_id("1:2");
	t2.set_generation(2);
	t2.set_scope("host-1");
	m1.set_kind("lock");
	m1.set_opaque_id("m1");
	m1.set_generation(1);
	m1.set_scope("host-1");
	m2.set_kind("lock");
	m2.set_opaque_id("m2");
	m2.set_generation(1);
	m2.set_scope("host-1");

	auto* a1 = input.add_events();
	*a1 = make_base("s", 1, 100);
	*a1->mutable_actor() = t1;
	*a1->add_resources() = m1;
	a1->mutable_synchronization()->set_action(causality::v1::Synchronization::ACQUIRE);
	a1->mutable_synchronization()->set_outcome(causality::v1::SATISFIED);

	auto* a2 = input.add_events();
	*a2 = make_base("s", 2, 110);
	*a2->mutable_actor() = t2;
	*a2->add_resources() = m2;
	a2->mutable_synchronization()->set_action(causality::v1::Synchronization::ACQUIRE);
	a2->mutable_synchronization()->set_outcome(causality::v1::SATISFIED);

	auto* w1 = input.add_events();
	*w1 = make_base("s", 3, 200);
	*w1->mutable_actor() = t1;
	w1->mutable_wait()->set_wait_id("w1");
	w1->mutable_wait()->set_mode(causality::v1::ALL);
	*w1->mutable_wait()->add_prerequisites() = m2;

	auto* w2 = input.add_events();
	*w2 = make_base("s", 4, 210);
	*w2->mutable_actor() = t2;
	w2->mutable_wait()->set_wait_id("w2");
	w2->mutable_wait()->set_mode(causality::v1::ALL);
	*w2->mutable_wait()->add_prerequisites() = m1;

	*input.mutable_target() = w2->id();
	causality::v1::Diagnosis diag;
	causality::Window win(input, {}, diag);
	causality::ResourceGraph rg;
	rg.build(win);
	auto cycles = rg.detect_cycles();
	ASSERT_FALSE(cycles.empty());
	EXPECT_TRUE(cycles[0].confirmed);
}

}  // namespace
}  // namespace etrace
