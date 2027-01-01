#include <gtest/gtest.h>

#include <chrono>
#include <filesystem>
#include <string>

#include "agent/delivery/priority_queues.h"
#include "agent/policy.h"
#include "analysis/probe_plan.h"
#include "capture/local_config.h"
#include "capture/local_plan.h"
#include "platform/config.h"
#include "platform/digest.h"
#include "platform/error.h"
#include "recorder/io.h"
#include "testutil.h"

namespace etrace {
namespace {
using namespace std::chrono_literals;

TEST(LocalPlanStoreRollingBudget, DecodesPolicyRecoversUnresolvedGrantOnRestartAndEnforcesWindowLimits) {
	testing::TempDir tmp;
	const auto root = std::filesystem::path(tmp.path());
	const auto state_dir = root / "state";
	std::filesystem::create_directories(state_dir);
	std::filesystem::permissions(state_dir, std::filesystem::perms::owner_all);

	const std::string yaml =
	        "schema: etrace.local/v1\n"
	        "host_id: node-a\n"
	        "tenant: tenant-a\n"
	        "state_dir: " +
	        state_dir.string() +
	        "\n"
	        "control:\n"
	        "  socket: " +
	        (root / "agent.sock").string() +
	        "\n"
	        "  allowed_uids: [0]\n"
	        "causality:\n"
	        "  job_id: train-job\n"
	        "  target_pid: 4242\n"
	        "  linux_events: true\n"
	        "  adaptive: true\n"
	        "  allowed_probes: [futex_sync]\n"
	        "  trigger_wait_ns: 1000000\n"
	        "incident:\n"
	        "  enabled: true\n"
	        "  min_free_bytes: 1\n"
	        "  rolling_ppm:\n"
	        "    enabled: true\n"
	        "    base_ppm: 6000\n"
	        "    enhanced_ppm: 50000\n"
	        "    reserve_ppm: 1000\n"
	        "    max_duration_s: 30\n";

	auto cfg = capture::parse_local(yaml);
	cfg.validate();
	EXPECT_TRUE(cfg.incident.rolling_ppm.enabled);
	EXPECT_EQ(cfg.incident.rolling_ppm.enhanced_ppm, 50000u);

	auto invalid_cfg = cfg;
	invalid_cfg.incident.rolling_ppm.enhanced_ppm = 6500;
	EXPECT_THROW(invalid_cfg.validate(), Error);

	causality::v1::PlanAssignment unresolved;
	unresolved.set_fence(1);
	unresolved.set_policy_epoch(2);
	unresolved.set_diagnosis_id(sha256_hex("prior-incident"));
	unresolved.set_revision(1);
	unresolved.set_grant_start_ns(3590LL * 1'000'000'000LL);
	unresolved.set_issued_ns(3590LL * 1'000'000'000LL);
	unresolved.set_expires_ns(3610LL * 1'000'000'000LL);
	auto* plan = unresolved.mutable_plan();
	plan->set_host(cfg.host_id);
	plan->set_provider("etrace-linux");
	plan->add_sources("futex_sync");
	plan->set_ttl_seconds(20);
	unresolved.set_plan_id(causality::plan_identifier(unresolved.diagnosis_id(), unresolved.revision(), *plan, 2));
	recorder::io::replace(state_dir / "grant.pb", unresolved.SerializeAsString());

	recorder::pb::CaptureMetadata meta;
	meta.set_host_id(cfg.host_id);
	meta.set_tenant(cfg.tenant);
	meta.set_job_id(cfg.facts.job_id);
	meta.set_run_id("run-1");
	meta.set_session_id(sha256_hex("session"));
	meta.set_boot_id("boot-1");
	meta.set_process_generation("100");

	recorder::History history(cfg.recorder, meta);
	capture::LocalPlanStore store(cfg, history, log::Logger::discard(), meta);

	EXPECT_EQ(store.rolling_spent_ppm_s(3605, 300), 880000ULL);
	EXPECT_FALSE(store.reserve_rolling_budget("next-incident", 1, 3605, 20));
	EXPECT_TRUE(store.reserve_rolling_budget("next-incident", 1, 3920, 20));
}

TEST(PolicyControllerArbiter, ArbitratesDiscreteLadderRecoversAfterSixWindowsAndLatchesOnReadbackMismatch) {
	auto node = YAML::Load(R"(
enabled: true
interval: 1s
cooldown: 0s
max_events_per_interval: 2500
min_events_per_interval: 250
min_sample_percent: 1
max_sample_percent: 10
target_event_rate: 2500
max_cpu_ratio: 0.10
max_bpf_ratio: 0.10
sample_ladder: [1, 2, 5, 10]
)");
	agent::policy::Config cfg;
	config::decode(node, cfg, "policy");
	cfg.validate();
	ASSERT_EQ(cfg.sample_ladder.size(), 4u);

	auto bad_cfg = cfg;
	bad_cfg.sample_ladder = {5, 2};
	EXPECT_THROW(bad_cfg.validate(), Error);

	bool inject_readback_mismatch = false;
	agent::policy::Decision initial{1500, 64, 5, "dwarf"};
	agent::policy::Controller controller(
	        cfg, initial, [] { return agent::policy::Signals{}; },
	        [&](const agent::policy::Decision& d) -> agent::policy::ApplyResult {
		        auto applied = d;
		        if (inject_readback_mismatch)
			        applied.sample_percent = 5;
		        return {true, applied};
	        },
	        log::Logger::discard());

	agent::policy::Signals prev{};
	agent::policy::Signals high{};
	high.cpu_seconds = 0.09;
	high.queue_saturation = 0.95;
	high.dwarf_available = true;

	const auto stepped_down = controller.step(prev, high, 1s);
	EXPECT_EQ(stepped_down.sample_percent, 2u);
	EXPECT_EQ(stepped_down.unwind_mode, "frame_pointer");
	EXPECT_EQ(controller.readback_failures(), 0u);

	agent::policy::Signals high2 = high;
	high2.cpu_seconds = 0.18;
	const auto stepped_down_again = controller.step(high, high2, 1s);
	EXPECT_EQ(stepped_down_again.sample_percent, 1u);

	agent::policy::Signals cursor = high2;
	for (int i = 0; i < 5; ++i) {
		agent::policy::Signals healthy = cursor;
		healthy.cpu_seconds += 0.02;
		healthy.queue_saturation = 0.10;
		EXPECT_EQ(controller.step(cursor, healthy, 1s).sample_percent, 1u);
		cursor = healthy;
	}
	agent::policy::Signals sixth = cursor;
	sixth.cpu_seconds += 0.02;
	sixth.queue_saturation = 0.10;
	EXPECT_EQ(controller.step(cursor, sixth, 1s).sample_percent, 2u);

	inject_readback_mismatch = true;
	agent::policy::Signals high3 = sixth;
	high3.cpu_seconds += 0.09;
	const auto mismatched = controller.step(sixth, high3, 1s);
	EXPECT_EQ(mismatched.sample_percent, 2u);
	EXPECT_EQ(controller.readback_failures(), 1u);

	inject_readback_mismatch = false;
	agent::policy::Signals post_mismatch = high3;
	for (int i = 0; i < 7; ++i) {
		agent::policy::Signals healthy = post_mismatch;
		healthy.cpu_seconds += 0.02;
		healthy.queue_saturation = 0.10;
		EXPECT_LE(controller.step(post_mismatch, healthy, 1s).sample_percent, 2u);
		post_mismatch = healthy;
	}
}

TEST(DeliveryFlowQueueIntegration, ClassifiesLanesAndComposesFlowControlWithFourQueueDispatcher) {
	using namespace agent::delivery;
	EXPECT_EQ(classify_fact_lane(true, true, true), TrafficLane::control_and_gaps);
	EXPECT_EQ(classify_fact_lane(false, false, true), TrafficLane::history_backfill);
	EXPECT_EQ(classify_fact_lane(false, true, false), TrafficLane::optional_details);
	EXPECT_EQ(classify_fact_lane(false, false, false), TrafficLane::core_facts);

	FlowControl flow(10s);
	FourQueueDispatcher queues(FourQueueConfig{
	        .control_max_bytes = 256,
	        .core_facts_max_bytes = 256,
	        .optional_details_max_bytes = 256,
	        .history_backfill_max_bytes = 256,
	});
	const auto t0 = FlowControl::Clock::now();

	EXPECT_FALSE(queues.admit_with_flow_control(flow, t0, 0.75, false, false, TrafficLane::history_backfill, "bf"));
	EXPECT_TRUE(queues.admit_with_flow_control(flow, t0, 0.75, false, false, TrafficLane::optional_details, "opt"));
	EXPECT_TRUE(queues.admit_with_flow_control(flow, t0, 0.75, false, false, TrafficLane::core_facts, "core"));

	EXPECT_FALSE(
	        queues.admit_with_flow_control(flow, t0 + 1s, 0.10, false, true, TrafficLane::core_facts, "core2"));
	EXPECT_TRUE(
	        queues.admit_with_flow_control(flow, t0 + 1s, 0.10, false, true, TrafficLane::control_and_gaps, "gap"));
}

}  // namespace
}  // namespace etrace
