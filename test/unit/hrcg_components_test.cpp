#include <gtest/gtest.h>

#include <chrono>
#include <vector>

#include "agent/policy/cai.h"
#include "agent/source/capability.h"
#include "agent/source/scheduler/state_machine.h"
#include "analysis/critical_path.h"
#include "app/graph_worker.h"
#include "causality/rules.h"
#include "causality/window.h"
#include "graph_worker/k8s_lease.h"
#include "graph_worker/lease.h"

namespace etrace {
namespace {

using namespace std::chrono_literals;

TEST(CriticalPathSlack, ComputesZeroSlackOnCriticalAndPositiveOnParallelBranch) {
	// Node 0: target (duration 10, depends on 1 and 2)
	// Node 1: slow branch (duration 50)
	// Node 2: fast branch (duration 20)
	std::vector<causality::DagNode> graph{
	        {.duration = 10, .prerequisites = {1, 2}},
	        {.duration = 50, .prerequisites = {}},
	        {.duration = 20, .prerequisites = {}},
	};
	auto path = causality::critical_path(graph, 0);
	ASSERT_TRUE(path.duration.has_value());
	EXPECT_EQ(*path.duration, 60u);
	ASSERT_EQ(path.slack_ns.size(), 3u);
	EXPECT_EQ(path.slack_ns[0], 0u);
	EXPECT_EQ(path.slack_ns[1], 0u);
	EXPECT_EQ(path.slack_ns[2], 30u);
}

TEST(RuleRegistry, GeneratesResourceScopedCandidatesWithoutOverwritingSemantic) {
	causality::v1::WindowInput input;
	input.set_tenant("t1");
	input.set_job_id("job1");
	input.set_begin_ns(0);
	input.set_end_ns(1000);
	input.set_revision(1);

	auto* e1 = input.add_events();
	e1->mutable_id()->set_source_instance("src-a");
	e1->mutable_id()->set_sequence(1);
	e1->set_schema_version(1);
	e1->set_host_id("host-1");
	e1->set_job_id("job1");
	e1->set_provider("test");
	e1->mutable_stamp()->set_domain("mono");
	e1->mutable_stamp()->set_raw_ns(100);
	e1->mutable_stamp()->set_normalized_ns(100);
	e1->mutable_stamp()->set_uncertainty_ns(0);
	e1->mutable_stamp()->set_calibration_epoch(1);
	e1->mutable_synchronization()->set_action(causality::v1::Synchronization::RELEASE);
	e1->mutable_synchronization()->set_outcome(causality::v1::SATISFIED);
	auto* r1 = e1->add_resources();
	r1->set_kind("lock");
	r1->set_opaque_id("mtx-1");
	r1->set_generation(1);
	r1->set_scope("proc-1");

	auto* e2 = input.add_events();
	e2->mutable_id()->set_source_instance("src-a");
	e2->mutable_id()->set_sequence(2);
	e2->set_schema_version(1);
	e2->set_host_id("host-1");
	e2->set_job_id("job1");
	e2->set_provider("test");
	e2->mutable_stamp()->set_domain("mono");
	e2->mutable_stamp()->set_raw_ns(200);
	e2->mutable_stamp()->set_normalized_ns(200);
	e2->mutable_stamp()->set_uncertainty_ns(0);
	e2->mutable_stamp()->set_calibration_epoch(1);
	e2->mutable_synchronization()->set_action(causality::v1::Synchronization::ACQUIRE);
	e2->mutable_synchronization()->set_outcome(causality::v1::SATISFIED);
	*e2->add_resources() = *r1;

	*input.mutable_target() = e2->id();

	causality::v1::Diagnosis diag;
	causality::Window window(input, {}, diag);

	struct Collector final : public causality::IEdgeSink {
		std::vector<causality::v1::DependencyEdge> edges;
		bool accept(causality::v1::DependencyEdge edge) override {
			edges.push_back(std::move(edge));
			return true;
		}
	} sink;

	causality::default_rule_registry().generate_candidates(window, *e2, sink);
	ASSERT_EQ(sink.edges.size(), 1u);
	EXPECT_EQ(sink.edges[0].grade(), causality::v1::OBSERVED);
	EXPECT_EQ(sink.edges[0].relation(), causality::v1::OBSERVED_ASSOCIATION);
}

TEST(LocalLeaseCoordinator, EnforcesExclusionAndMonotonicFencing) {
	causality::LocalLeaseCoordinator coord;
	auto l1 = coord.acquire("t1:job1:0:100", "worker-a", 30s);
	ASSERT_TRUE(l1.has_value());
	EXPECT_EQ(l1->fencing_token, 1u);

	EXPECT_FALSE(coord.acquire("t1:job1:0:100", "worker-b", 30s).has_value());
	EXPECT_TRUE(coord.renew(*l1, 30s));
	EXPECT_TRUE(coord.valid(*l1));

	coord.release(*l1);
	EXPECT_FALSE(coord.valid(*l1));

	auto l2 = coord.acquire("t1:job1:0:100", "worker-b", 30s);
	ASSERT_TRUE(l2.has_value());
	EXPECT_GT(l2->fencing_token, l1->fencing_token);
}

TEST(SchedulerStateMachine, ConservesWallTimeAndDegradesOnGap) {
	agent::scheduler::StateMachine sm;
	agent::scheduler::ThreadKey k{.tgid = 100, .tid = 101, .start_time_ns = 1};

	sm.on_switch_in(k, 1000, 0);
	sm.on_switch_out(k, 1500, false, 0);  // 500 running
	auto wake = sm.on_wakeup(k, 2000);    // 500 blocked
	EXPECT_TRUE(wake.valid);
	auto dup_wake = sm.on_wakeup(k, 2100);  // idempotent
	EXPECT_FALSE(dup_wake.valid);
	sm.on_switch_in(k, 2300, 1);  // 300 runnable
	sm.on_gap(k, 2500);           // 200 running -> UNKNOWN

	auto acc = sm.snapshot(k, 3000);  // 500 unknown
	EXPECT_EQ(acc.running_ns, 700u);
	EXPECT_EQ(acc.blocked_ns, 500u);
	EXPECT_EQ(acc.runnable_ns, 300u);
	EXPECT_EQ(acc.unknown_ns, 500u);
	EXPECT_EQ(acc.total_ns(), 2000u);
}

TEST(CaiController, SustainedBacklogRetractsProbesUntilStableDrain) {
	using namespace agent::policy;
	const auto start = std::chrono::steady_clock::now();
	CaiController cai({.cooldown = 5s});
	causality::v1::ProbePlan plan;
	plan.add_sources("sched_detail");
	plan.set_ttl_seconds(60);
	ASSERT_EQ(cai.trigger(start, plan, {}).state, CaiState::targeted);
	CaiTelemetry pressure{.queue_saturation = .85};
	EXPECT_EQ(cai.tick(start + 1s, pressure).state, CaiState::targeted);
	EXPECT_EQ(cai.tick(start + 6s, pressure).state, CaiState::targeted);
	auto dropped = cai.tick(start + 11s, pressure);
	EXPECT_EQ(dropped.state, CaiState::degraded);
	EXPECT_TRUE(dropped.probes_changed);
	EXPECT_EQ(cai.tick(start + 20s, {.queue_saturation = .65}).state, CaiState::degraded);
	EXPECT_EQ(cai.tick(start + 21s, {}).state, CaiState::degraded);
	EXPECT_EQ(cai.tick(start + 25s, {.queue_saturation = .65}).state, CaiState::degraded);
	EXPECT_EQ(cai.tick(start + 26s, {}).state, CaiState::degraded);
	EXPECT_EQ(cai.tick(start + 31s, {}).state, CaiState::baseline);
}

TEST(CaiController, TransitionsThroughTargetedCooldownAndDegraded) {
	agent::policy::CaiBudget budget{
	        .max_events_per_second = 1000,
	        .max_active_sources = 4,
	        .min_dwell = 5s,
	        .cooldown = 30s,
	        .max_ttl = 60s,
	};
	agent::policy::CaiController cai(budget);
	const auto t0 = std::chrono::steady_clock::now();

	causality::v1::ProbePlan plan;
	plan.add_sources("futex_sync");
	plan.set_estimated_events_per_second(400);
	plan.set_ttl_seconds(10);

	agent::policy::CaiTelemetry healthy;
	auto a1 = cai.trigger(t0, plan, healthy);
	EXPECT_EQ(a1.state, agent::policy::CaiState::targeted);
	EXPECT_TRUE(a1.probes_changed);
	ASSERT_EQ(a1.active_sources.size(), 1u);

	// Before TTL expires, remains targeted.
	auto a2 = cai.tick(t0 + 5s, healthy);
	EXPECT_EQ(a2.state, agent::policy::CaiState::targeted);

	// After TTL + min_dwell, transitions to cooldown and clears probes.
	auto a3 = cai.tick(t0 + 11s, healthy);
	EXPECT_EQ(a3.state, agent::policy::CaiState::cooldown);
	EXPECT_TRUE(a3.probes_changed);
	EXPECT_TRUE(a3.active_sources.empty());

	// After cooldown, returns to baseline.
	auto a4 = cai.tick(t0 + 42s, healthy);
	EXPECT_EQ(a4.state, agent::policy::CaiState::baseline);

	// Kill switch forces immediate degradation.
	auto a5 = cai.trigger(t0 + 43s, plan, healthy);
	EXPECT_EQ(a5.state, agent::policy::CaiState::targeted);
	agent::policy::CaiTelemetry kill{.kill_switch = true};
	auto a6 = cai.tick(t0 + 44s, kill);
	EXPECT_EQ(a6.state, agent::policy::CaiState::degraded);
	EXPECT_TRUE(a6.active_sources.empty());
}

TEST(CapabilityProbe, FailsClosedWithoutBpfPermissions) {
	agent::ProbeEnvironment env{
	        .sys_btf_path = "/nonexistent/btf",
	        .tracefs_events_path = "/nonexistent/events",
	        .cgroup_root = "/nonexistent/cgroup",
	        .has_bpf_perm = false,
	};
	auto report = agent::probe_capabilities(env);
	EXPECT_FALSE(report.btf_available);
	EXPECT_FALSE(report.host_gpu);
	ASSERT_FALSE(report.sources.empty());
	for (const auto& s : report.sources) {
		EXPECT_FALSE(s.active());
		EXPECT_FALSE(s.unavailable_reason().empty());
	}
}

TEST(GraphWorkerConfig, PinsCoverageToUniqueDeviceAndIndependentAttestor) {
	std::string base = R"(
tenant: tenant
storage:
  driver: clickhouse
  options: {addrs: ["localhost:9000"], causality_enabled: true}
device_sources:
)";
	std::string source =
	        "  - {job: train, host: node, device: gpu0, generation: 4, source: activities, epoch: 7, attestor: "
	        "proof}\n";
	auto cfg = config::parse<app::graph_worker::Config>(base + source);
	ASSERT_EQ(cfg.budget.device_sources.size(), 1u);
	EXPECT_EQ(cfg.budget.device_sources.front().attestor, "proof");
	EXPECT_THROW(config::parse<app::graph_worker::Config>(base + source + source), Error);
	source.replace(source.find("proof"), 5, "activities");
	EXPECT_THROW(config::parse<app::graph_worker::Config>(base + source), Error);
}

TEST(GraphWorkerConfig, ParsesAndValidatesLeaseOptions) {
	const auto yaml = R"(
tenant: prod-tenant
poll_interval: 2s
storage:
  driver: clickhouse
  options:
    addrs: ["localhost:9000"]
    causality_enabled: true
lease:
  k8s_enabled: true
  worker_id: worker-pod-0
  ttl: 30s
  k8s_api_server: "https://kubernetes.default.svc:443"
  k8s_namespace: etrace
)";
	auto cfg = config::parse<app::graph_worker::Config>(yaml);
	EXPECT_TRUE(cfg.lease.k8s_enabled);
	EXPECT_EQ(cfg.lease.worker_id, "worker-pod-0");
	EXPECT_EQ(cfg.lease.k8s_namespace, "etrace");

	EXPECT_THROW(config::parse<app::graph_worker::Config>(R"(
tenant: prod-tenant
storage:
  driver: clickhouse
  options:
    addrs: ["localhost:9000"]
    causality_enabled: true
lease:
  k8s_enabled: true
  k8s_api_server: "not-a-url"
)"),
	             Error);
}

TEST(K8sLeaseConfig, ResolvesDefaultsFromNamespaceFileOrFallback) {
	auto resolved = causality::resolve_in_cluster_config({
	        .api_server = "https://10.96.0.1:443",
	        .namespace_file = "/nonexistent/namespace",
	});
	EXPECT_EQ(resolved.api_server, "https://10.96.0.1:443");
	EXPECT_EQ(resolved.ns, "default");
}

}  // namespace
}  // namespace etrace
