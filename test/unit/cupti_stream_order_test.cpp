#include <gtest/gtest.h>
#include "stream_order.h"

namespace etrace::sdk {
namespace {

void enqueue(StreamOrderTracker& tracker, uint32_t id, uint32_t context, uint32_t stream) {
	tracker.on_enqueue_enter(id, context, stream, false);
	tracker.on_enqueue_exit(id, true, context, stream, false);
}

TEST(CuptiOrder, ContextSyncDrainsOnlyMatchingEntryPrefix) {
	StreamOrderTracker tracker;
	enqueue(tracker, 1, 1, 7);
	enqueue(tracker, 2, 2, 7);
	enqueue(tracker, 3, 1, 8);
	auto ticket = tracker.begin_sync(1);
	enqueue(tracker, 4, 1, 7);
	tracker.finish_sync(ticket, true, 1);
	enqueue(tracker, 5, 1, 7);
	enqueue(tracker, 6, 2, 7);
	enqueue(tracker, 7, 1, 8);
	EXPECT_FALSE(tracker.consume(5, 1, 7, false, 0).prev_synced);
	EXPECT_FALSE(tracker.consume(6, 2, 7, false, 0).prev_synced);
	EXPECT_TRUE(tracker.consume(7, 1, 8, false, 0).prev_synced);
}

TEST(CuptiOrder, NoConsumptionAfterFailureSwitchResetOrReuse) {
	StreamOrderTracker tracker;
	enqueue(tracker, 1, 1, 7);
	auto failed = tracker.begin_sync(1, 7);
	tracker.finish_sync(failed, false, 1, 7);
	enqueue(tracker, 2, 1, 7);
	EXPECT_FALSE(tracker.consume(2, 1, 7, false, 0).prev_synced);
	auto moved = tracker.begin_sync(1, 7);
	tracker.finish_sync(moved, true, 2, 7);
	enqueue(tracker, 3, 1, 7);
	EXPECT_FALSE(tracker.consume(3, 1, 7, false, 0).prev_synced);
	auto old = tracker.begin_sync(1, 7);
	ASSERT_EQ(tracker.on_stream_destroy(1, 7), 1u);
	enqueue(tracker, 4, 1, 7);
	tracker.finish_sync(old, true, 1, 7);
	enqueue(tracker, 5, 1, 7);
	EXPECT_FALSE(tracker.consume(5, 1, 7, false, 0).prev_synced);
	auto ok = tracker.begin_sync(1, 7);
	tracker.finish_sync(ok, true, 1, 7);
	enqueue(tracker, 6, 1, 7);
	EXPECT_TRUE(tracker.consume(6, 1, 7, false, 0).prev_synced);
	EXPECT_GT(tracker.take_lost(), 0u);
	EXPECT_EQ(tracker.take_lost(), 0u);
}

TEST(CuptiOrder, FailedOldGenerationDoesNotRollbackNewStream) {
	StreamOrderTracker tracker;
	tracker.on_enqueue_enter(1, 1, 7, false);
	EXPECT_EQ(tracker.on_stream_destroy(1, 7), 1u);
	enqueue(tracker, 2, 1, 7);
	tracker.on_enqueue_exit(1, false, 1, 7, false);
	enqueue(tracker, 3, 1, 7);
	const auto current = tracker.consume(3, 1, 7, false, 0);
	EXPECT_EQ(current.generation, 2u);
	EXPECT_EQ(current.sequence, 2u);
}

TEST(CuptiOrder, DuplicateCorrelationAcrossContextsNeverCreatesForeignPrefix) {
	StreamOrderTracker tracker;
	enqueue(tracker, 10, 1, 7);
	enqueue(tracker, 10, 2, 7);
	EXPECT_FALSE(tracker.consume(10, 1, 7, false, 0).sequence);
	EXPECT_FALSE(tracker.consume(10, 2, 7, false, 0).sequence);
	EXPECT_GT(tracker.take_lost(), 0u);
}

TEST(CuptiOrder, UnknownActivityCannotInheritReusedStreamGeneration) {
	StreamOrderTracker tracker;
	enqueue(tracker, 10, 1, 7);
	tracker.on_marker_enter(11, 1, 7);
	tracker.on_marker_exit(11, true, 1, 7);
	tracker.on_marker_enter(12, 1, 7);
	tracker.on_marker_exit(12, false, 1, 7);
	ASSERT_EQ(tracker.on_stream_destroy(1, 7), 1u);
	EXPECT_EQ(tracker.resolve_marker(20, 1, 7).generation, 0u);
	EXPECT_EQ(tracker.resolve_marker(11, 2, 7).generation, 0u);
	EXPECT_EQ(tracker.resolve_marker(12, 1, 7).generation, 0u);
	EXPECT_FALSE(tracker.has_correlation(12));
	EXPECT_EQ(tracker.consume(10, 2, 7, false, 0).generation, 0u);
	EXPECT_EQ(tracker.consume(20, 1, 7, false, 0).generation, 0u);
	EXPECT_EQ(tracker.resolve_marker(11, 1, 7).generation, 1u);
	EXPECT_EQ(tracker.consume(10, 1, 7, false, 0).generation, 1u);
}

TEST(CuptiOrder, MissingExitCapacityIsBoundedAndReported) {
	StreamOrderTracker tracker;
	enqueue(tracker, 1, 1, 1);
	for (size_t i = 0; i < StreamOrderTracker::kMaxPendingSyncs; ++i)
		ASSERT_NE(tracker.begin_sync(1, 1), 0u);
	EXPECT_EQ(tracker.begin_sync(1, 1), 0u);
	EXPECT_GT(tracker.take_lost(), 0u);
}
}  // namespace
}  // namespace etrace::sdk
