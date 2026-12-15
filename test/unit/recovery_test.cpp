#include <gtest/gtest.h>
#include <filesystem>
#include "core/causality/clock.h"
#include "platform/error.h"
#include "platform/spool.h"
#include "testutil.h"

namespace etrace {
namespace {
TEST(DurableDelivery, RejectsOversizeAndPreservesBacklog) {
	testing::TempDir dir;
	spool::Spool q(dir.path(), 4);
	q.put("keep");
	EXPECT_THROW(q.put("large"), Error);
	ASSERT_TRUE(q.peek());
	EXPECT_EQ(q.peek()->data, "keep");
	EXPECT_EQ(q.bytes(), 4);
}
TEST(DurableDelivery, RecoversLegacyAndIsolatesCorruption) {
	testing::TempDir dir;
	testing::write_file(dir / "001.rec", "legacy");
	{
		spool::Spool s(dir.path(), 1024);
		ASSERT_TRUE(s.peek());
		EXPECT_EQ(s.peek()->data, "legacy");
		s.ack(s.peek()->id);
		s.put("good");
		auto name = s.peek()->id;
		s.put("next");
		testing::write_file(dir / name, "evil");
	}
	spool::Spool s(dir.path(), 1024);
	auto front = s.peek();
	ASSERT_TRUE(front);
	EXPECT_EQ(front->data, "next");
	EXPECT_EQ(s.size(), 1u);
	EXPECT_EQ(s.bytes(), 4);
}
TEST(DurableDelivery, NoSilentAckOnRemovalFailure) {
	testing::TempDir dir;
	spool::Spool s(dir.path(), 1024);
	s.put("data");
	auto name = s.peek()->id;
	std::filesystem::rename(dir / name, dir / "backup");
	std::filesystem::create_directory(dir / name);
	EXPECT_THROW(s.ack(name), Error);
	EXPECT_EQ(s.size(), 1u);
}
TEST(ClockHealth, ForwardWallStepStartsANewEpoch) {
	causality::ClockCalibrator clock;
	clock.add_sample("monotonic", {1000000000, 5000000000});
	clock.add_sample("monotonic", {2000000000, 6000000000});
	auto before = clock.calibration("monotonic");
	clock.add_sample("monotonic", {3000000000, 7100000000});
	auto after = clock.calibration("monotonic");
	EXPECT_GT(after.epoch, before.epoch);
	EXPECT_EQ(after.offset_ns, 4100000000);
}
}  // namespace
}  // namespace etrace
