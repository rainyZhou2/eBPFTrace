#include <gtest/gtest.h>

#include <future>

#include "collector/grpc.h"

namespace etrace::collector {
namespace {

TEST(FactAdmission, ChargesBothDimensionsAtomicallyAcrossJobs) {
	constexpr auto bytes = causality::kFactBatchBytes;
	constexpr auto events = causality::kFactBatchLimit;
	FactAdmission admission({100, bytes * 2, 10, events * 2}, {100, bytes, 10, events}, 1);
	const std::chrono::steady_clock::time_point start{};
	auto held = admission.acquire("a", 1, 1, start);
	ASSERT_TRUE(held);
	EXPECT_FALSE(admission.acquire("a", 1, 1, start));
	held.reset();
	EXPECT_FALSE(admission.acquire("a", bytes, 1, start));
	EXPECT_FALSE(admission.acquire("a", 1, events, start));
	EXPECT_TRUE(admission.acquire("a", bytes - 1, events - 1, start));
	EXPECT_TRUE(admission.acquire("b", bytes, events, start));
	EXPECT_FALSE(admission.acquire("c", 1, 1, start));
	EXPECT_FALSE(admission.acquire("a", 10, 1, start + 50ms));
	EXPECT_TRUE(admission.acquire("a", 10, 1, start + 100ms));
	EXPECT_FALSE(admission.acquire("a", 1, 1, start));
	EXPECT_FALSE(admission.acquire("a", 1, 1, start + 100ms));
}

TEST(FactAdmission, SlowJobDoesNotOccupyAnotherJobsWriteSlot) {
	FactAdmission admission({}, {}, 1);
	auto permit = admission.acquire("slow", 20, 2);
	ASSERT_TRUE(permit);
	auto attempt = std::async(std::launch::async, [&] {
		return !admission.acquire("slow", 10, 1) && admission.acquire("small", 10, 1).has_value();
	});
	EXPECT_TRUE(attempt.get());
	permit.reset();
	EXPECT_TRUE(admission.acquire("slow", 10, 1));
}

TEST(FactAdmission, RejectsPermanentlyUnsatisfiableLimits) {
	EXPECT_THROW(config::parse<FactPolicy>("job_quota: {bytes_per_second: 100, burst_bytes: 10}"), Error);
	EXPECT_THROW(config::parse<FactPolicy>("tenant_quota: {events_per_second: 1}"), Error);
	EXPECT_THROW(config::parse<FactPolicy>("max_job_inflight: 33"), Error);
	const auto policy = config::parse<FactPolicy>(
	        "max_job_inflight: 4\njob_quota: {events_per_second: 2000, burst_events: 4096}\n"
	        "tenant_quota: {bytes_per_second: 5000, burst_bytes: 8388608}");
	EXPECT_EQ(policy.max_job_inflight, 4U);
	EXPECT_EQ(policy.job_quota.burst_events, 4096U);
	EXPECT_EQ(policy.tenant_quota.burst_bytes, 8388608U);
}

}  // namespace
}  // namespace etrace::collector
