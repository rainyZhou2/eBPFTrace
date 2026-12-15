#include <gtest/gtest.h>

#include "agent/fact_runtime.h"
#include "agent/source/fact_pipeline.h"
#include "agent/source/time_sync.h"
#include "testutil.h"

namespace etrace {
namespace {
namespace v1 = causality::v1;
constexpr int64_t base = 1700000000000000000;
v1::Event wait_event(int64_t t = base, uint64_t sequence = 1) {
	v1::Event e;
	e.set_job_id("train");
	e.set_host_id("node");
	e.set_provider("etrace-linux");
	e.set_schema_version(1);
	e.mutable_id()->set_source_instance("sched");
	e.mutable_id()->set_sequence(sequence);
	auto* stamp = e.mutable_stamp();
	stamp->set_domain("unix");
	stamp->set_normalized_ns(t);
	stamp->set_raw_ns(t);
	stamp->set_calibration_epoch(1);
	stamp->set_uncertainty_ns(100);
	*e.mutable_wait()->mutable_end() = *stamp;
	e.mutable_wait()->mutable_end()->set_raw_ns(t + 1000);
	e.mutable_wait()->mutable_end()->set_normalized_ns(t + 1000);
	return e;
}
TEST(HostClock, ExternalOffsetsExpireAndNeverGrantFalseCertainty) {
	auto raw = R"({"source":"ptp","observed_ns":1700000000000000000,"offset_ns":-1500,"uncertainty_ns":1000})";
	auto fresh = agent::parse_sync(raw, base + 100);
	ASSERT_TRUE(fresh.synced);
	auto stale = agent::parse_sync(raw, base + 61000000000);
	EXPECT_FALSE(stale.synced);
	EXPECT_FALSE(agent::parse_sync("{}", base).synced);
	agent::FactPipeline pipe({.host_id = "node", .job_id = "train"});
	pipe.set_sync(fresh);
	ASSERT_TRUE(pipe.emit(wait_event()).ok());
	pipe.set_sync(stale);
	ASSERT_TRUE(pipe.emit(wait_event(base + 1500, 2)).ok());
	ASSERT_TRUE(pipe.flush({}).ok());
	auto batches = pipe.drain_batches(base);
	ASSERT_EQ(batches.size(), 1);
	ASSERT_EQ(batches[0].events_size(), 2);
	const auto& first = batches[0].events(0);
	const auto& last = batches[0].events(1);
	EXPECT_EQ(first.stamp().normalized_ns(), base - 1500);
	EXPECT_GE(first.stamp().uncertainty_ns(), 1100);
	EXPECT_FALSE(causality::time_range(last.stamp()));
	EXPECT_NE(first.stamp().calibration_epoch(), last.stamp().calibration_epoch());
	EXPECT_EQ(causality::elapsed(first.stamp(), first.wait().end()), 1000u);
}
TEST(Capture, DeliveryRangesSeparateHolesAndSources) {
	v1::FactBatch b;
	for (auto n : {4, 1, 2, 2})
		*b.add_events() = wait_event(base + n, n);
	auto* event = b.add_events();
	*event = wait_event();
	event->mutable_id()->set_source_instance("other");
	auto gaps = agent::delivery_gaps(b, "loss");
	ASSERT_EQ(gaps.size(), 3);
	EXPECT_EQ(gaps.back().affected_source(), "sched");
	EXPECT_EQ(gaps[1].first_missing(), 1);
	EXPECT_EQ(gaps[1].last_missing(), 2);
	EXPECT_EQ(gaps[1].first_time_ns(), base + 1);
	EXPECT_EQ(gaps[1].last_time_ns(), base + 1002);
}
}  // namespace
}  // namespace etrace
