#include "causality/partition/shard.h"
#include <gtest/gtest.h>
#include "analysis/path_witness.h"
#include "causality/partition/frontier.h"
#include "causality/partition/window_graph.h"
#include "platform/digest.h"

namespace etrace::causality::partition {
namespace {
TEST(Shard, RestoredPortsTrackLateBranchesAndTiesAfterTakeover) {
	std::vector<DagNode> dag{{2, {}}, {8, {}}, {7, {0}}, {3, {1}}, {0, {2, 3}}};
	for (size_t i = 5; i < 30; ++i)
		dag.push_back({1, {i - 1}});
	std::vector<std::string> ids;
	for (size_t i = 0; i < dag.size(); ++i)
		ids.push_back(sha256_hex(std::to_string(i)));
	Frontier state;
	auto check = [&] {
		auto recovered = state;
		auto result = recovered.propagate(dag, 29, ids, {});
		auto cold = critical_path(dag, 29);
		EXPECT_EQ(result.duration, cold.duration);
		EXPECT_EQ(result.critical_parents, cold.critical_parents);
		EXPECT_EQ(result.first_work, cold.first_work);
		EXPECT_EQ(result.slack_ns, cold.slack_ns);
		state = std::move(recovered);
	};
	check();
	ASSERT_EQ(state.reused, 0u);
	check();
	EXPECT_EQ(state.reused, 30u);
	dag[0].duration = 4;
	check();
	EXPECT_EQ(state.reused, 27u);
	dag[0].duration = 5;
	check();
	EXPECT_EQ(state.reused, 0u);
	dag.push_back({1, {3}});
	ids.push_back(sha256_hex("late"));
	check();
	EXPECT_EQ(state.reused, 30u);
	dag[0].prerequisites = {29};
	check();
	EXPECT_TRUE(state.finishes.empty());
}
TEST(Shard, LateArrivalChangesWinnerAndStopsAtStablePort) {
	std::vector<DagNode> dag{{2, {}}, {8, {}}, {7, {0}}, {3, {1}}, {0, {2, 3}}};
	for (size_t i = 5; i < 30; ++i)
		dag.push_back({1, {i - 1}});
	detail::PathCache cache;
	auto compare = [&] {
		auto path = cache.refresh(dag, 29);
		auto cold = critical_path(dag, 29);
		EXPECT_EQ(path.duration, cold.duration);
		EXPECT_EQ(path.critical_parents, cold.critical_parents);
		EXPECT_EQ(path.slack_ns, cold.slack_ns);
	};
	compare();
	dag[0].duration = 4;
	compare();
	EXPECT_EQ(cache.updated, 3u);
	dag[0].duration = 5;
	compare();
	EXPECT_EQ(cache.updated, dag.size());
	dag[0].prerequisites = {29};
	compare();
	EXPECT_EQ(cache.updated, dag.size());
}
TEST(Shard, ProjectionRejectsSameSizeVariantOrMissingSegment) {
	v1::WindowInput input;
	input.set_job_id("j");
	for (unsigned i : {3, 4, 5}) {
		auto& event = *input.add_events();
		event.set_job_id("j");
		event.mutable_id()->set_source_instance("a");
		event.mutable_id()->set_sequence(i);
	}
	WindowGraph graph;
	ASSERT_TRUE(graph.append(index_leaf(input, 0, 4, {}), {}));
	ASSERT_TRUE(graph.verifies(input, {"a"}, 4));
	input.mutable_events(0)->set_job_id("k");
	EXPECT_FALSE(graph.verifies(input, {"a"}, 4));
	input.mutable_events(0)->set_job_id("j");
	input.mutable_events()->RemoveLast();
	EXPECT_FALSE(graph.verifies(input, {"a"}, 4));
}
TEST(Shard, SourceGraphFollowsReturningEdgesAndBoundedExpansion) {
	WindowGraph graph;
	for (int i = 0; i < 320; ++i) {
		v2::LeafGraph leaf;
		auto& port = *leaf.add_sources();
		port.set_id(std::to_string(i));
		port.set_first(1);
		port.set_last(2000);
		port.set_rows(2000);
		port.set_bytes(100000);
		if (i == 0)
			port.add_prerequisites("319");
		if (i == 319 || i == 2)
			port.add_resources("gate");
		ASSERT_TRUE(graph.append(leaf, {}));
	}
	EXPECT_EQ(graph.select("0", {}), (std::vector<std::string>{"0", "2", "319"}));
	EXPECT_TRUE(graph.select("0", {.max_events = 5999}).empty());
}
TEST(Shard, ResolvesLocalWorkBeforeCrossingReturningEdges) {
	const std::vector<DagNode> graph{{2, {}}, {8, {}}, {7, {0}}, {3, {1}}, {0, {2, 3}}};
	const std::vector<size_t> owners{0, 0, 1, 1, 0};
	auto parts = split(graph, owners, 2, "snap", {});
	ASSERT_EQ(parts.size(), 2u);
	std::vector<v2::ShardResult> results;
	for (const auto& part : parts)
		results.push_back(resolve(part, 5, "plan", "input", {}));
	EXPECT_EQ(results[0].resolved_size(), 2);
	EXPECT_EQ(results[1].boundary_edges(), 2u);
	Trial trial{2};
	auto result = merge(graph, 4, owners, results, {}, trial);
	EXPECT_EQ(result.duration, 11u);
	EXPECT_EQ(result.critical_parents, critical_path(graph, 4).critical_parents);
	EXPECT_EQ(trial.processed, 5u);
	results[0].set_finishes(0, 50);
	EXPECT_FALSE(merge(graph, 4, owners, results, {}, trial).duration);
	EXPECT_EQ(trial.status, Status::mismatch);
	results.pop_back();
	EXPECT_FALSE(merge(graph, 4, owners, results, {}, trial).duration);
	EXPECT_EQ(trial.status, Status::invalid_plan);
}
TEST(Shard, CyclesAndIncompleteOwnershipNeverResolve) {
	const std::vector<DagNode> graph{{1, {1}}, {2, {0}}, {1, {0}}};
	const std::vector<size_t> owners{0, 1, 0};
	std::vector<v2::ShardResult> results;
	for (auto& part : split(graph, owners, 2, "snap", {}))
		results.push_back(resolve(part, 3, "plan", "input", {}));
	Trial trial{2};
	EXPECT_EQ(merge(graph, 2, owners, results, {}, trial).cyclic_or_downstream.size(), 3u);
	results[0].set_pending(1, 0);
	EXPECT_FALSE(merge(graph, 2, owners, results, {}, trial).duration);
	EXPECT_EQ(trial.status, Status::mismatch);
	SolveBudget budget;
	budget.max_edges = 2;
	EXPECT_TRUE(split(graph, owners, 2, "snap", budget).empty());
}
}  // namespace
}  // namespace etrace::causality::partition
