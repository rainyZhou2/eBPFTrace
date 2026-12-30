#include <gtest/gtest.h>
#include <nlohmann/json.hpp>

#include "toolkit/host_arrivals.h"

namespace etrace::toolkit {
namespace {
namespace f = causality::v1;

TEST(GpuBinding, OnlyCanonicalPhysicalUuidSpellingIsInterchangeable) {
	const std::string full = "GPU-12345678-abcd-4455-8888-112233445566";
	const std::string raw = "12345678abcd44558888112233445566";
	EXPECT_TRUE(same_gpu(full, raw));
	EXPECT_TRUE(same_gpu(raw, full));
	EXPECT_FALSE(same_gpu(full, "12345678abcd44558888112233445567"));
	EXPECT_FALSE(same_gpu("GPU-1234567-8abcd-4455-8888-112233445566", raw));
	EXPECT_FALSE(same_gpu("MIG-" + full, raw));
	EXPECT_FALSE(same_gpu("GPU-00000000-0000-0000-0000-000000000000", std::string(32, '0')));
}

class HostArrivalTest : public ::testing::Test {
protected:
	RunInventory run{"tenant", "job", "run", "world", "1", "digest", {0, 1, 2}};
	HostArrivals arrivals;
	void add(uint32_t rank, int64_t ns, bool clock = true, int pid = 42, uint64_t seq = 1,
	         const char* op = "all_reduce", uint32_t attempt = 0, uint64_t pidns = 9) {
		auto host = "node" + std::to_string(rank);
		Member member{rank, host, "archive", "device", 1, "boot", "100"};
		archive::v1::CaptureMetadata meta;
		meta.set_inventory_digest(run.digest);
		meta.set_host_id(host);
		meta.set_rank(rank);
		meta.set_target_pid(42);
		meta.set_scope("pidns:9");
		meta.set_boot_id("boot");
		meta.set_process_generation("100");
		f::Event e;
		e.set_host_id(host);
		e.set_job_id(run.job_id);
		e.set_provider("etrace-pytorch");
		e.mutable_id()->set_source_instance(host);
		e.mutable_id()->set_sequence(seq);
		e.mutable_stamp()->set_normalized_ns(ns);
		e.mutable_stamp()->set_uncertainty_ns(3);
		e.mutable_stamp()->set_calibration_epoch(1);
		auto* scope = e.mutable_execution_scope();
		scope->set_pid_namespace(pidns);
		scope->set_host_tgid(pid);
		scope->set_host_boot_id("boot");
		scope->mutable_process()->set_generation(100);
		auto* c = e.mutable_collective();
		c->set_group_uuid("world");
		c->set_membership_epoch(1);
		c->set_sequence_namespace("train");
		c->set_sequence(2);
		c->set_attempt(attempt);
		c->set_phase(f::HOST_ARRIVAL);
		c->set_rank_space(f::RANK_GLOBAL);
		c->set_rank(rank);
		c->mutable_operation()->set_name(op);
		c->mutable_operation()->set_dtype("float32");
		c->mutable_operation()->set_count(1);
		c->set_bytes(4);
		for (auto r : run.expected)
			c->add_members(r);
		arrivals.observe(run, member, meta, e, clock, 5);
	}
};

TEST_F(HostArrivalTest, UnorderedEvidenceAndIdenticalReplayHaveOneWinner) {
	add(2, 200);
	add(0, 100);
	add(2, 200);
	add(1, 110);
	const auto result = arrivals.report(run, {});
	ASSERT_EQ(result.size(), 1u);
	EXPECT_EQ(result[0]["latest_rank"], 2);
	EXPECT_EQ(result[0]["minimum_lead_ns"], 80);
	EXPECT_EQ(arrivals.report(run, {"source_sequence_gap"})[0]["status"], "incomplete");
}

TEST_F(HostArrivalTest, MissingAndOverlappingIntervalsDoNotIdentifyOneRank) {
	add(0, 100);
	add(1, 200);
	EXPECT_EQ(arrivals.report(run, {})[0]["status"], "incomplete");
	add(2, 210);
	const auto row = arrivals.report(run, {})[0];
	EXPECT_EQ(row["status"], "ambiguous");
	EXPECT_FALSE(row.contains("latest_rank"));
	EXPECT_EQ(row["candidates"], (std::vector<int>{1, 2}));
}

TEST_F(HostArrivalTest, WrongProcessStaleClockAndRetryCannotCompleteTheRound) {
	add(0, 100);
	add(1, 200, false);
	add(2, 500, true, 88);
	add(2, 600, true, 42, 2, "all_reduce", 1);
	const auto report = arrivals.report(run, {});
	ASSERT_EQ(report.size(), 2u);
	for (const auto& row : report)
		EXPECT_EQ(row["status"], "incomplete");
}

TEST_F(HostArrivalTest, ConflictingDescriptorAndRepeatedRankBlockAttribution) {
	add(0, 100);
	add(1, 200);
	add(2, 500, true, 42, 1, "all_gather");
	EXPECT_EQ(arrivals.report(run, {})[0]["status"], "incomplete");
	add(2, 500, true, 42, 2);
	EXPECT_FALSE(arrivals.report(run, {})[0].contains("latest_rank"));
}

TEST_F(HostArrivalTest, MissingClockAndReusedPidFailIndependently) {
	for (uint32_t attempt = 0; attempt < 3; ++attempt) {
		add(0, 100, true, 42, attempt + 1, "all_reduce", attempt);
		add(1, 200, true, 42, attempt + 1, "all_reduce", attempt);
		add(2, 400, attempt != 0, attempt == 1 ? 99 : 42, attempt + 1, "all_reduce", attempt,
		    attempt == 2 ? 10 : 9);
	}
	const auto report = arrivals.report(run, {});
	ASSERT_EQ(report.size(), 3u);
	for (const auto& row : report)
		EXPECT_EQ(row["reason"], "unverified_arrival");
}

TEST_F(HostArrivalTest, BudgetExhaustionInvalidatesEarlierWinners) {
	add(0, 100);
	add(1, 200);
	add(2, 400);
	for (uint32_t attempt = 1; attempt <= 128; ++attempt)
		add(1, 200, true, 42, attempt + 1, "all_reduce", attempt);
	const auto report = arrivals.report(run, {});
	ASSERT_EQ(report.size(), 1u);
	EXPECT_EQ(report[0]["reason"], "host_arrival_limit");
	EXPECT_FALSE(report[0].contains("latest_rank"));
}
}  // namespace
}  // namespace etrace::toolkit
