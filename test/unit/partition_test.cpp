#include <gtest/gtest.h>

#include <algorithm>
#include <numeric>
#include <random>
#include <stdexcept>

#include "causality/partition/components.h"
#include "causality/partition/execution.h"

namespace etrace::causality::partition {
namespace {

TEST(Partition, RandomRepartitionPreservesTiesSlackAndWitnesses) {
	std::mt19937 rng(71);
	for (size_t shards : {1, 2, 8, 32, 320}) {
		for (int sample = 0; sample < 30; ++sample) {
			std::vector<DagNode> graph(640);
			std::vector<size_t> owners(graph.size());
			std::iota(owners.begin(), owners.end(), 0);
			std::shuffle(owners.begin(), owners.end(), rng);
			for (size_t i = 0; i < graph.size(); ++i) {
				owners[i] %= shards;
				auto& node = graph[i];
				node.duration = rng() % 6;
				node.release_ns = rng() % 4;
				if (i) {
					std::set<size_t> parents{rng() % i, rng() % i, rng() % i};
					node.prerequisites.assign(parents.begin(), parents.end());
				}
			}
			const auto target = graph.size() - 1;
			const auto expected = critical_path(graph, target);
			Trial trial{shards};
			const auto actual = execute(graph, target, owners, {}, trial);
			ASSERT_EQ(trial.status, Status::ok);
			EXPECT_EQ(trial.processed, graph.size());
			EXPECT_EQ(trial.boundary_edges > 0, shards > 1);
			EXPECT_EQ(expected.duration, actual.duration);
			EXPECT_EQ(expected.first_work, actual.first_work);
			EXPECT_EQ(expected.slack_ns, actual.slack_ns);
			EXPECT_EQ(expected.critical_parents, actual.critical_parents);
			EXPECT_TRUE(std::ranges::is_permutation(expected.critical, actual.critical));
		}
	}
}

TEST(Partition, PreservesAlternativesAcrossReturningBoundaries) {
	std::vector<DagNode> graph{{2, {}}, {8, {}}, {7, {0}}, {3, {1}}, {0, {2, 3}}};
	const std::vector<size_t> owners{0, 0, 1, 1, 0};
	Trial trial{2};
	EXPECT_EQ(execute(graph, 4, owners, {}, trial).duration, 11U);
	graph[1].duration = 6;
	auto tied = execute(graph, 4, owners, {}, trial);
	EXPECT_EQ(tied.first_work, (std::set<size_t>{0, 1}));
	graph[1].duration = 4;
	EXPECT_EQ(execute(graph, 4, owners, {}, trial).duration, 9U);
	EXPECT_EQ(trial.boundary_edges, 4U);
	graph[0].prerequisites.push_back(4);
	EXPECT_EQ(execute(graph, 4, owners, {}, trial).cyclic_or_downstream, (std::set<size_t>{0, 2, 4}));
}

TEST(Partition, OverlapAndSerialDeviceSynchronizationHaveDifferentCriticalPaths) {
	constexpr uint64_t ms = 1000000;
	std::vector<DagNode> graph{{10 * ms, {}}, {100 * ms, {}}, {0, {0, 1}}};
	const std::vector<size_t> owners{0, 1, 2};
	Trial trial{3};
	auto evaluate = [&] { return execute(graph, 2, owners, {}, trial); };
	EXPECT_EQ(evaluate().first_work, (std::set<size_t>{1}));
	EXPECT_EQ(evaluate().duration, 100 * ms);
	graph[0].duration = 0;
	EXPECT_EQ(evaluate().duration, 100 * ms);
	graph[0].duration = 100 * ms;
	graph[1].duration = 10 * ms;
	EXPECT_EQ(evaluate().first_work, (std::set<size_t>{0}));
	graph[1].prerequisites = {0};
	EXPECT_EQ(evaluate().duration, 110 * ms);
}

TEST(Partition, MissingOwnershipBudgetCancellationAndOverflowNeverReturnAPath) {
	std::vector<DagNode> graph{{UINT64_MAX, {}}, {1, {0}}};
	const std::vector<size_t> owners{0, 1};
	Trial trial{2};
	EXPECT_FALSE(execute(graph, 1, owners, {}, trial).duration);
	EXPECT_EQ(trial.status, Status::incomplete);
	EXPECT_FALSE(execute(graph, 1, {}, {}, trial).duration);
	EXPECT_EQ(trial.status, Status::invalid_plan);
	SolveBudget budget;
	budget.max_edges = 0;
	EXPECT_FALSE(execute(graph, 1, owners, budget, trial).duration);
	EXPECT_EQ(trial.status, Status::edge_limit);
	std::stop_source source;
	budget.stop = source.get_token();
	source.request_stop();
	EXPECT_FALSE(execute(graph, 1, owners, budget, trial).duration);
	EXPECT_EQ(trial.status, Status::interrupted);
}

TEST(Partition, LocalCyclesMayJoinThroughRemoteEdges) {
	EXPECT_THROW(cycles({}, 0), std::invalid_argument);
	EXPECT_THROW(cycles({{2}}, 1), std::invalid_argument);
	const Adjacency graph{{2}, {3}, {0, 1}, {1, 0}, {0}, {5}, {7}, {}};
	for (size_t shards : {1, 2, 8, 32, 320}) {
		auto result = cycles(graph, shards);
		for (auto& component : result)
			std::ranges::sort(component);
		std::ranges::sort(result);
		EXPECT_EQ(result, (Adjacency{{0, 1, 2, 3}, {5}}));
	}
}

}  // namespace
}  // namespace etrace::causality::partition
