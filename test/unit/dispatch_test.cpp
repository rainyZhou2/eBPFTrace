#include <gtest/gtest.h>

#include <set>
#include <thread>

#include "agent/delivery/dispatch.h"
#include "agent/delivery/flow_control.h"
#include "testutil.h"

namespace etrace {
namespace {
TEST(WalDispatch, ReplayFairnessAndRetryIsolationPreserveTheLegacyQueue) {
	testing::TempDir dir;
	{
		spool::Spool before(dir.path(), 4096);
		before.put("first");
		before.put("second");
	}
	spool::Spool queue(dir.path(), 4096);
	for (unsigned i = 0; i < 8; ++i)
		queue.put(std::to_string(i));
	agent::delivery::Dispatch original(nullptr);
	auto first = original.next(queue);
	ASSERT_TRUE(first);
	ASSERT_EQ(first->data, "first");
	agent::delivery::RecoveryBudget budget(1024);
	agent::delivery::Dispatch dispatch(&budget);
	for (unsigned i = 0; i < 4; ++i) {
		auto r = dispatch.next(queue);
		ASSERT_TRUE(r);
		EXPECT_EQ(r->data, std::to_string(i));
		queue.ack(r->id);
		dispatch.delivered();
	}
	auto replay = dispatch.next(queue);
	ASSERT_TRUE(replay);
	EXPECT_EQ(replay->data, "first");
	dispatch.failed({.initial = 10s, .jitter = 0});
	for (unsigned i = 4; i < 8; ++i) {
		auto r = dispatch.next(queue);
		ASSERT_TRUE(r);
		EXPECT_EQ(r->data, std::to_string(i));
		queue.ack(r->id);
		dispatch.delivered();
	}
	EXPECT_FALSE(dispatch.next(queue));
	EXPECT_EQ(queue.size(), 2u);
	auto pending = original.next(queue);
	ASSERT_TRUE(pending);
	EXPECT_EQ(pending->id, replay->id);
}

TEST(WalDispatch, ExpirationQuarantineAndEvictionKeepBothCursorsValid) {
	testing::TempDir dir;
	spool::Spool queue(dir.path(), 6);
	using Lane = spool::Spool::Lane;
	queue.put("abc");
	auto old = queue.peek(Lane::backlog, spool::Spool::Clock::now());
	ASSERT_TRUE(old);
	queue.put("new");
	auto fresh = queue.peek(Lane::recent);
	ASSERT_TRUE(fresh);
	testing::write_file(dir / fresh->id, "bad");
	queue.put("one");
	EXPECT_EQ(queue.evicted(), 1u);
	queue.ack(old->id);
	auto remaining = queue.peek(Lane::recent);
	ASSERT_TRUE(remaining);
	EXPECT_EQ(remaining->data, "one");
	EXPECT_EQ(queue.corrupted(), 1u);
	queue.ack(remaining->id);
	EXPECT_FALSE(queue.peek());
	EXPECT_EQ(queue.bytes(), 0);
}

TEST(WalDispatch, ConcurrentAdmissionAndRecoveryDoNotDuplicateOrSkipRecords) {
	testing::TempDir dir;
	{
		spool::Spool before(dir.path(), 4096);
		for (int i = 0; i < 16; ++i)
			before.put(std::to_string(i));
	}
	spool::Spool queue(dir.path(), 4096);
	agent::delivery::RecoveryBudget budget(1 << 20);
	agent::delivery::Dispatch dispatch(&budget);
	std::jthread writer([&] {
		for (int i = 16; i < 64; ++i)
			queue.put(std::to_string(i));
	});
	std::set<std::string> ids;
	const auto until = std::chrono::steady_clock::now() + 10s;
	while (ids.size() < 64 && std::chrono::steady_clock::now() < until) {
		auto r = dispatch.next(queue);
		if (!r) {
			std::this_thread::sleep_for(1ms);
			continue;
		}
		ASSERT_TRUE(ids.insert(r->data).second);
		queue.ack(r->id);
		dispatch.delivered();
	}
	writer.join();
	EXPECT_EQ(ids.size(), 64u);
	EXPECT_EQ(queue.size(), 0u);
	EXPECT_EQ(queue.evicted(), 0u);
	EXPECT_EQ(queue.corrupted(), 0u);
}
}  // namespace
}  // namespace etrace
