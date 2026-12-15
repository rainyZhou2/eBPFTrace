#include <gtest/gtest.h>

#include "causality/incremental.h"

namespace etrace::causality {
namespace {

TEST(IncrementalDag, ChangesOnlyFlowToAffectedDescendantsAndDoNotLeakBetweenScenarios) {
	IncrementalDag graph({{5, {1, 2}}, {30, {3}}, {60, {}}, {20, {}}}, 0);
	ASSERT_EQ(graph.duration(), 65u);
	EXPECT_EQ(graph.replay({{3, 10}}), 65u);
	EXPECT_EQ(graph.recomputed_nodes(), 3u);
	EXPECT_EQ(graph.replay({{2, 20}}), 55u);
	EXPECT_EQ(graph.recomputed_nodes(), 2u);
	EXPECT_EQ(graph.replay({{2, 20}, {3, 10}}), 45u);
	EXPECT_FALSE(graph.replay({{0, 20}}));
	EXPECT_EQ(graph.replay({}), 65u);
}

TEST(IncrementalDag, RejectsCyclesUnknownDurationsAndOverflow) {
	EXPECT_FALSE(IncrementalDag({{5, {0}}}, 0).duration());
	EXPECT_FALSE(IncrementalDag({{std::nullopt, {}}}, 0).duration());
	EXPECT_FALSE(IncrementalDag({{1, {1}}, {UINT64_MAX, {}}}, 0).duration());
	EXPECT_FALSE(IncrementalDag({{5, {2}}}, 0).duration());
}

}  // namespace
}  // namespace etrace::causality
