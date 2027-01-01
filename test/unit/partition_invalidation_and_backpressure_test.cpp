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

TEST(PlanManifestSelectiveReuse, ReusesCleanShardsPropagatesLeafBoundaryInvalidationAndFallsBackOverThirtyPercent) {
	v2::RevisionManifest root;
	root.set_diagnosis_id("diag-1");
	root.set_revision(1);
	root.set_cutoff(1000);
	for (int i = 0; i < 4; ++i)
		root.add_shard_results("res-" + std::to_string(i));

	v2::PlanManifest prior;
	prior.set_tenant("tenant-a");
	prior.set_diagnosis_id("diag-1");
	prior.set_revision(1);
	prior.set_cutoff(1000);
	prior.set_algorithm("window-sources-v1");
	prior.set_request_digest("req-1");
	prior.set_policy_digest("pol-1");
	prior.set_route_digest("route-1");
	prior.set_cluster_uid("cluster-1");
	prior.set_routing_epoch(3);
	prior.set_segment_size(128);
	prior.set_max_events(10000);
	for (int i = 0; i < 4; ++i) {
		prior.add_shard_inputs("in-" + std::to_string(i));
		prior.add_row_counts(100);
		prior.add_byte_counts(1024);
	}

	v2::PlanManifest next = prior;
	next.set_revision(2);
	next.set_cutoff(2000);
	next.set_shard_inputs(1, "in-1-mutated");

	const auto inv = partition::apply_plan_reuse(root, prior, next);
	EXPECT_FALSE(inv.requires_full_solve);
	EXPECT_EQ(next.previous_cutoff(), 1000);
	ASSERT_EQ(next.reuse_results_size(), 4);
	EXPECT_EQ(next.reuse_results(0), "res-0");
	EXPECT_EQ(next.reuse_results(1), "");
	EXPECT_EQ(next.reuse_results(2), "res-2");
	EXPECT_EQ(next.reuse_results(3), "res-3");

	v2::PlanManifest over_leaf_budget = prior;
	over_leaf_budget.set_revision(2);
	over_leaf_budget.set_cutoff(2000);
	over_leaf_budget.set_shard_inputs(0, "in-0-mutated");
	over_leaf_budget.set_shard_inputs(1, "in-1-mutated");
	const auto full_by_leaves = partition::apply_plan_reuse(root, prior, over_leaf_budget);
	EXPECT_TRUE(full_by_leaves.requires_full_solve);
	EXPECT_EQ(over_leaf_budget.reuse_results_size(), 0);

	v2::PlanManifest over_row_budget = prior;
	over_row_budget.set_row_counts(0, 500);
	v2::PlanManifest prior_skewed = prior;
	prior_skewed.set_row_counts(0, 500);
	over_row_budget.set_revision(2);
	over_row_budget.set_cutoff(2000);
	over_row_budget.set_shard_inputs(0, "in-0-mutated");
	const auto full_by_rows = partition::apply_plan_reuse(root, prior_skewed, over_row_budget);
	EXPECT_TRUE(full_by_rows.requires_full_solve);
	EXPECT_EQ(over_row_budget.reuse_results_size(), 0);

	v2::PlanManifest epoch_changed = next;
	epoch_changed.clear_reuse_results();
	epoch_changed.clear_previous_cutoff();
	epoch_changed.set_routing_epoch(4);
	EXPECT_TRUE(partition::apply_plan_reuse(root, prior, epoch_changed).requires_full_solve);
	EXPECT_EQ(epoch_changed.reuse_results_size(), 0);

	std::vector<v2::LeafGraph> leaves(4);
	for (int i = 0; i < 4; ++i)
		leaves[i].set_shard(i);
	leaves[0].add_sources()->set_id("rank-0");
	auto* dep_src = leaves[1].add_sources();
	dep_src->set_id("rank-1");
	dep_src->add_prerequisites("rank-0");
	leaves[2].add_sources()->set_id("rank-2");
	leaves[3].add_sources()->set_id("rank-3");

	v2::PlanManifest frontier_next = prior;
	frontier_next.set_revision(2);
	frontier_next.set_cutoff(2000);
	frontier_next.set_shard_inputs(0, "in-0-mutated");
	const auto transitive =
	        partition::evaluate_plan_invalidation(root, prior, frontier_next, leaves, /*max_dirty_ratio=*/0.60);
	EXPECT_FALSE(transitive.requires_full_solve);
	EXPECT_EQ(transitive.dirty_leaves, (std::set<uint32_t>{0, 1}));
	EXPECT_EQ(transitive.reusable_leaves, (std::set<uint32_t>{2, 3}));
	EXPECT_TRUE(transitive.affected_boundaries.contains("src:rank-0"));
}

}  // namespace
}  // namespace etrace::causality
