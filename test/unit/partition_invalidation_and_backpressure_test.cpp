#include <gtest/gtest.h>

#include <cstdint>
#include <set>
#include <string>
#include <vector>

#include "agent/delivery/priority_queues.h"
#include "causality/partition/invalidation.h"
#include "causality/v2/partition.pb.h"

namespace etrace::causality {
namespace {

TEST(PartitionV2MessagesAndInvalidation, SerializesNewOptionalMessagesAndPropagatesDirtyLeavesSelectively) {
	v2::JobCut cut;
	cut.set_tenant("tenant-a");
	cut.set_cluster_uid("cluster-1");
	cut.set_job_attempt("train-1024-a1");
	cut.set_receive_cutoff_ns(5000000);
	cut.set_routing_epoch(2);
	v2::JobCut parsed;
	ASSERT_TRUE(parsed.ParseFromString(cut.SerializeAsString()));
	EXPECT_EQ(parsed.job_attempt(), "train-1024-a1");

	v2::InventoryPage page;
	page.set_page_index(0);
	auto* dev = page.add_devices();
	dev->set_device_uuid("GPU-0001");
	dev->set_owner_rank(0);
	EXPECT_EQ(page.devices_size(), 1);

	partition::PartitionInvalidationIndex index("policy-v1", "route-v1", "owners-v1", /*max_dirty_ratio=*/0.50);
	index.register_leaf(0, {"rank0@epoch1", "rank1@epoch1"}, {}, {"port-coll-0"}, {"step-target"});
	index.register_leaf(1, {"rank2@epoch1", "rank3@epoch1"}, {"port-coll-0"}, {"port-coll-1"}, {"step-target"});
	index.register_leaf(2, {"rank4@epoch1", "rank5@epoch1"}, {}, {"port-indep"}, {"other-target"});
	index.register_leaf(3, {"rank6@epoch1", "rank7@epoch1"}, {}, {}, {});

	const auto plan = index.invalidate({"rank0@epoch1"}, "policy-v1", "route-v1", "owners-v1");
	EXPECT_FALSE(plan.requires_full_solve);
	EXPECT_EQ(plan.dirty_leaves, (std::set<uint32_t>{0, 1}));
	EXPECT_EQ(plan.reusable_leaves, (std::set<uint32_t>{2, 3}));
	EXPECT_EQ(plan.affected_targets, (std::set<std::string>{"step-target"}));

	const auto policy_drift = index.invalidate({"rank0@epoch1"}, "policy-v2", "route-v1", "owners-v1");
	EXPECT_TRUE(policy_drift.requires_full_solve);

	const auto heavy_dirty =
	        index.invalidate({"rank0@epoch1", "rank4@epoch1"}, "policy-v1", "route-v1", "owners-v1");
	EXPECT_TRUE(heavy_dirty.requires_full_solve);
}

TEST(FourQueueBackpressure, PreservesControlAndCoreFactsShedsOptionalDetailsAndStaggersRecovery) {
	agent::delivery::FourQueueConfig cfg{
	        .control_max_bytes = 64,
	        .core_facts_max_bytes = 256,
	        .optional_details_max_bytes = 128,
	        .history_backfill_max_bytes = 256,
	};
	agent::delivery::FourQueueDispatcher queues(cfg);

	EXPECT_TRUE(queues.enqueue(agent::delivery::TrafficLane::optional_details, "stack-1",
	                           agent::delivery::Pressure::normal));
	EXPECT_FALSE(queues.enqueue(agent::delivery::TrafficLane::optional_details, "stack-2",
	                            agent::delivery::Pressure::degraded));
	EXPECT_FALSE(queues.enqueue(agent::delivery::TrafficLane::history_backfill, "hist-1",
	                            agent::delivery::Pressure::throttle));
	EXPECT_TRUE(queues.enqueue(agent::delivery::TrafficLane::core_facts, "fact-1",
	                           agent::delivery::Pressure::degraded));
	EXPECT_TRUE(queues.enqueue(agent::delivery::TrafficLane::control_and_gaps, "withdraw-1",
	                           agent::delivery::Pressure::protected_stop));

	std::vector<std::string> drained;
	while (auto item = queues.dequeue_next(/*allow_backfill=*/false))
		drained.push_back(std::move(item->payload));
	ASSERT_EQ(drained.size(), 3U);
	EXPECT_EQ(drained[0], "withdraw-1");
	EXPECT_EQ(drained[1], "fact-1");
	EXPECT_EQ(drained[2], "stack-1");

	EXPECT_FALSE(queues.unclosed_shutdown_marked());
	EXPECT_FALSE(queues.enqueue(agent::delivery::TrafficLane::control_and_gaps, std::string(128, 'x'),
	                            agent::delivery::Pressure::normal));
	EXPECT_TRUE(queues.unclosed_shutdown_marked());

	const uint64_t d_a = agent::delivery::stagger_recovery_delay_ms("node-0001", 30000);
	const uint64_t d_b = agent::delivery::stagger_recovery_delay_ms("node-0002", 30000);
	EXPECT_LT(d_a, 30000U);
	EXPECT_LT(d_b, 30000U);
	EXPECT_EQ(d_a, agent::delivery::stagger_recovery_delay_ms("node-0001", 30000));
	EXPECT_NE(d_a, d_b);
}

}  // namespace
}  // namespace etrace::causality
