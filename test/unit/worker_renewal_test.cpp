#include <gtest/gtest.h>
#include <thread>
#include "graph_worker/heartbeat.h"
#include "platform/sync.h"
namespace etrace {
namespace {
TEST(WorkerRenewal, RenewsDuringProcessingAndStopsOnFencingLoss) {
	causality::LocalLeaseCoordinator local;
	auto held = local.acquire("partition", "worker", 300ms);
	ASSERT_TRUE(held);
	auto logger = log::Logger::discard();
	causality::LeaseHeartbeat keep(local, *held, 300ms, logger);
	std::this_thread::sleep_for(650ms);
	EXPECT_FALSE(local.acquire("partition", "peer", 300ms));
	local.release(*held);
	auto next = local.acquire("partition", "peer", 1s);
	ASSERT_TRUE(next);
	EXPECT_FALSE(sleep_for(keep.token(), 1s));
	EXPECT_FALSE(keep.finish());
	EXPECT_TRUE(local.valid(*next));
}
TEST(WorkerRenewal, EndsBeforeGuardReleasesLease) {
	causality::LocalLeaseCoordinator local;
	auto held = local.acquire("queue", "w", 5s);
	ASSERT_TRUE(held);
	auto logger = log::Logger::discard();
	auto start = std::chrono::steady_clock::now();
	{
		causality::LeaseHeartbeat keep(local, *held, 5s, logger);
		EXPECT_TRUE(keep.finish());
	}
	EXPECT_LT(std::chrono::steady_clock::now() - start, 1s);
	EXPECT_TRUE(local.acquire("queue", "peer", 1s).has_value());
}
}  // namespace
}  // namespace etrace
