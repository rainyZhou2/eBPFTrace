#include <gtest/gtest.h>
#include <thread>
#include <vector>
#include "stream_order.h"

namespace etrace::sdk {
namespace {

void enqueue(StreamOrderTracker& tracker, uint32_t id, uint32_t context, uint32_t stream) {
	tracker.on_enqueue_enter(id, context, stream, false);
	tracker.on_enqueue_exit(id, true, context, stream, false);
}

TEST(CuptiOrder, EntryStreamIdentityIsScopedToAnApiCallAndContext) {
	constexpr auto first = stream_cookie(1, 0);
	constexpr auto nested = stream_cookie(UINT32_MAX, UINT32_MAX - 1);
	EXPECT_EQ(entry_stream(UINT32_MAX, nested), UINT32_MAX - 1);
	EXPECT_EQ(entry_stream(1, first), 0u);
	EXPECT_EQ(entry_stream(2, first), UINT32_MAX);
	EXPECT_EQ(entry_stream(1, 0), UINT32_MAX);
	EXPECT_EQ(stream_cookie(0, 7), 0u);
	EXPECT_EQ(stream_cookie(1, UINT32_MAX), 0u);
}

TEST(CuptiOrder, DestroyDuringMarkerCannotCommitAStaleEntryStream) {
	StreamOrderTracker tracker;
	enqueue(tracker, 1, 1, 7);
	tracker.on_marker_enter(2, 1, 7);
	EXPECT_EQ(tracker.on_stream_destroy(1, 7), 1u);
	enqueue(tracker, 3, 1, 7);
	tracker.on_marker_exit(2, true, 1, 7);
	EXPECT_FALSE(tracker.resolve_marker(2, 1, 7).prefix);
	EXPECT_FALSE(tracker.has_correlation(2));
	EXPECT_EQ(tracker.take_lost(), 1u);
	tracker.on_marker_enter(4, 1, 7);
	tracker.on_marker_exit(4, true, 1, 7);
	const auto current = tracker.resolve_marker(4, 1, 7);
	EXPECT_EQ(current.generation, 2u);
	EXPECT_EQ(current.prefix, 1u);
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

TEST(CuptiOrder, RecycledTicketsDoNotInheritConsumedOrAbortedState) {
	StreamOrderTracker tracker;
	constexpr uint32_t count = StreamOrderTracker::kMaxCorrelations + 64;
	for (uint32_t i = 1; i <= count; ++i) {
		enqueue(tracker, i, 1, 7);
		ASSERT_EQ(tracker.consume(i, 1, 7, false, 0).sequence, i);
		const auto marker = count + i;
		tracker.on_marker_enter(marker, 1, 7);
		tracker.on_marker_exit(marker, i > 64, 1, 7);
		if (i > 64) {
			ASSERT_EQ(tracker.resolve_marker(marker, 1, 7).prefix, i);
		}
	}
	EXPECT_FALSE(tracker.has_correlation(64));
	EXPECT_TRUE(tracker.has_correlation(65));
	EXPECT_FALSE(tracker.has_correlation(count + 64));
	EXPECT_TRUE(tracker.has_correlation(count + 65));
	EXPECT_EQ(tracker.take_lost(), 0u);
}

TEST(CuptiOrder, ConcurrentStreamsKeepIndependentSyncAndMarkerPrefixes) {
	StreamOrderTracker tracker;
	std::vector<std::jthread> threads;
	for (uint32_t stream = 1; stream <= 4; ++stream) {
		threads.emplace_back([&tracker, stream] {
			for (uint32_t i = 1; i <= 2048; ++i) {
				const auto id = (stream << 16) + 2 * i;
				enqueue(tracker, id, 1, stream);
				const auto order = tracker.consume(id, 1, stream, false, 0);
				ASSERT_EQ(order.sequence, i);
				ASSERT_EQ(order.prev_synced, i > 1);
				const auto ticket = tracker.begin_sync(1, stream);
				tracker.finish_sync(ticket, true, 1, stream);
				tracker.on_marker_enter(id + 1, 1, stream);
				tracker.on_marker_exit(id + 1, true, 1, stream);
				const auto marker = tracker.resolve_marker(id + 1, 1, stream);
				ASSERT_EQ(marker.prefix, i);
				ASSERT_TRUE(marker.prev_synced);
			}
		});
	}
	threads.clear();
	EXPECT_EQ(tracker.pending_syncs(), 0u);
	EXPECT_EQ(tracker.take_lost(), 0u);
}

TEST(CuptiOrder, ReusingPendingNodesCountsEveryEviction) {
	StreamOrderTracker tracker;
	constexpr uint32_t limit = StreamOrderTracker::kMaxCorrelations;
	for (uint32_t i = 1; i <= limit + 2; ++i) {
		enqueue(tracker, i, 1, 7);
		tracker.on_marker_enter(limit + 2 + i, 1, 7);
	}
	EXPECT_EQ(tracker.take_lost(), 4u);
	EXPECT_FALSE(tracker.has_correlation(2));
	EXPECT_FALSE(tracker.has_correlation(limit + 4));
	EXPECT_EQ(tracker.consume(3, 1, 7, false, 0).sequence, 3u);
	tracker.on_marker_exit(limit + 5, true, 1, 7);
	EXPECT_EQ(tracker.resolve_marker(limit + 5, 1, 7).prefix, 3u);
}
}  // namespace
}  // namespace etrace::sdk
