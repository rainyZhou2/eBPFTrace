#include <gtest/gtest.h>
#include <limits>

#include "agent/source/latency_frame.h"

namespace etrace::agent {
namespace {
std::string frame(uint64_t first = 7) {
	std::string wire = "ETL1";
	auto put = [&](uint64_t value, size_t n) {
		for (size_t i = 0; i < n; ++i)
			wire += static_cast<char>(value >> (i * 8));
	};
	for (auto field : {2, 3, 4, 0})
		put(field, 2);
	wire.append(16, '\x1a');
	put(first, 8);
	put(1, 8);
	wire += "jobhost";
	for (int i = 1; i < 3; ++i) {
		put(i, 1);
		put(10 * i, 8);
		put(10 * i + 5, 8);
	}
	return wire;
}

TEST(LatencyFrame, ReconstructsOnlyBoundedIntervalsForTheLocalJob) {
	auto rows = decode_latency_frame(frame(), "job", "host");
	ASSERT_EQ(rows.size(), 2u);
	EXPECT_EQ(rows[0].id().source_instance(), "1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a");
	EXPECT_EQ(rows[0].id().sequence(), 7u);
	EXPECT_EQ(rows[1].id().sequence(), 8u);
	EXPECT_EQ(rows[0].observation().kind(), causality::v1::ObservedInterval::TTFT);
	EXPECT_EQ(rows[1].observation().kind(), causality::v1::ObservedInterval::TPOT);
	EXPECT_EQ(rows[0].stamp().normalized_ns(), 10);
	EXPECT_EQ(rows[1].observation().end().normalized_ns(), 25);
	EXPECT_EQ(rows[0].stamp().uncertainty_ns(), 1u);
	EXPECT_EQ(rows[0].provider(), "etrace-pytorch");
}

TEST(LatencyFrame, InvalidTailOrHeaderRejectsTheWholeFrame) {
	auto wire = frame();
	EXPECT_TRUE(decode_latency_frame(wire, "other", "host").empty());
	EXPECT_TRUE(decode_latency_frame(wire, "job", "other").empty());
	EXPECT_TRUE(decode_latency_frame(frame(0), "job", "host").empty());
	EXPECT_TRUE(decode_latency_frame(frame(UINT64_MAX), "job", "host").empty());
	EXPECT_TRUE(decode_latency_frame(wire + 'x', "job", "host").empty());
	for (size_t n = 0; n < wire.size(); ++n)
		EXPECT_TRUE(decode_latency_frame(wire.substr(0, n), "job", "host").empty());
	for (auto pos : {0, 4, 6, 8, 10, 43, 68, 76, 84}) {
		auto invalid = wire;
		invalid[pos] = '\xff';
		EXPECT_TRUE(decode_latency_frame(invalid, "job", "host").empty()) << pos;
	}
}
}  // namespace
}  // namespace etrace::agent
