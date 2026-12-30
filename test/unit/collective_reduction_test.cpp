#include <gtest/gtest.h>

#include <algorithm>
#include <numeric>
#include <random>

#include "causality/partition/collective_reduction.h"
#include "platform/digest.h"

namespace etrace::causality::partition {
namespace {
using Member = v1::AggregateNode::Member;
struct Gate {
	ReadinessPlan plan{sha256_hex("attempt/pg/epoch/operation/ready/cut"), 7, v1::ALL};
	std::vector<ReadinessPage> pages;

	Gate(size_t count, size_t width = 256) {
		for (size_t i = 0; i < count; ++i) {
			if (i % width == 0)
				pages.push_back({plan.cut_digest, plan.generation, static_cast<uint32_t>(i)});
			auto rank = static_cast<uint32_t>(2 * i + 3);
			plan.required.push_back(rank);
			auto& member = pages.back().members.emplace_back();
			member.set_rank(rank);
			member.mutable_evidence()->set_source_instance("provider-" + std::to_string(rank));
			member.mutable_evidence()->set_sequence(1);
			member.set_earliest_ns(100);
			member.set_latest_ns(100);
		}
	}
	Readiness reduce(SolveBudget budget = {}) const {
		return reduce_readiness(plan, pages.size(), [&](size_t i) { return pages.at(i); }, budget);
	}
	static void stamp(Member& member, int64_t lower, int64_t upper) {
		member.set_earliest_ns(lower);
		member.set_latest_ns(upper);
	}
};

TEST(CollectiveReduction, K20LateEvidenceCanChangeWinnerWithoutChangingCompletion) {
	Gate gate(1024);
	auto& a = gate.pages[0].members[33];
	auto& b = gate.pages[3].members[10];
	Gate::stamp(a, 180, 180);
	Gate::stamp(b, 162, 162);
	auto first = gate.reduce();
	ASSERT_EQ(first.status, Status::ok);
	ASSERT_EQ(first.candidates.size(), 1u);
	EXPECT_EQ(first.candidates.front().rank(), a.rank());
	EXPECT_EQ(first.single_rank_limit_ns, 18u);
	Gate::stamp(b, 180, 180);
	auto tied = gate.reduce();
	ASSERT_EQ(tied.status, Status::ok);
	ASSERT_EQ(tied.candidates.size(), 2u);
	EXPECT_EQ(tied.second_latest->earliest, 180);
	EXPECT_FALSE(tied.single_rank_limit_ns);
	EXPECT_NE(first.digest, tied.digest);
	Gate::stamp(a, 162, 162);
	auto changed = gate.reduce();
	ASSERT_EQ(changed.status, Status::ok);
	ASSERT_EQ(changed.candidates.size(), 1u);
	EXPECT_EQ(changed.candidates.front().rank(), b.rank());
	EXPECT_EQ(changed.threshold->earliest, first.threshold->earliest);
	EXPECT_NE(first.digest, changed.digest);
}

TEST(CollectiveReduction, AllTiedRanksRemainReferencedAcrossOddAndReorderedPages) {
	Gate gate(1024, 231);
	auto all = gate.reduce();
	ASSERT_EQ(all.status, Status::ok);
	ASSERT_EQ(all.candidates.size(), 1024u);
	EXPECT_FALSE(all.single_rank_limit_ns);
	std::ranges::reverse(gate.pages);
	auto reordered = gate.reduce();
	EXPECT_EQ(all.digest, reordered.digest);
	ASSERT_EQ(reordered.candidates.size(), 1024u);
	for (size_t i = 0; i < all.candidates.size(); ++i)
		EXPECT_EQ(reordered.candidates[i].rank(), gate.plan.required[i]);
	SolveBudget small;
	small.max_result_bytes = 128;
	EXPECT_EQ(gate.reduce(small).status, Status::incomplete);
}

TEST(CollectiveReduction, K21OwnershipMovesInvalidateOldPagesAndDoNotChangeTiming) {
	Gate gate(257);
	auto before = gate.reduce();
	++gate.plan.generation;
	EXPECT_EQ(gate.reduce().status, Status::invalid_plan);
	for (auto& page : gate.pages)
		page.generation = gate.plan.generation;
	auto moved = gate.reduce();
	ASSERT_EQ(moved.status, Status::ok);
	EXPECT_EQ(moved.threshold->earliest, before.threshold->earliest);
	EXPECT_NE(moved.digest, before.digest);
	gate.pages.back().cut_digest = sha256_hex("different-attempt");
	EXPECT_EQ(gate.reduce().status, Status::invalid_plan);
}

TEST(CollectiveReduction, K22RejectsGapsDuplicateEvidenceAndDoubleOwnership) {
	Gate gate(512);
	*gate.pages.back().members[0].mutable_evidence() = gate.pages.front().members[0].evidence();
	EXPECT_EQ(gate.reduce().status, Status::mismatch);
	gate.pages[1].members[0].mutable_evidence()->set_sequence(2);
	gate.pages[1].offset = 0;
	EXPECT_EQ(gate.reduce().status, Status::invalid_plan);
	gate.pages[1].offset = 256;
	gate.pages[0].members.pop_back();
	EXPECT_EQ(gate.reduce().status, Status::incomplete);
	gate.plan.truncated = true;
	EXPECT_FALSE(gate.reduce().threshold);
}

TEST(CollectiveReduction, AmbiguousIntervalsAndBoundaryTiesIncludeEveryPossibleCandidate) {
	Gate gate(4, 2);
	Gate::stamp(gate.pages[0].members[0], 5, 50);
	Gate::stamp(gate.pages[0].members[1], 10, 15);
	Gate::stamp(gate.pages[1].members[0], 16, 20);
	Gate::stamp(gate.pages[1].members[1], 21, 23);
	auto all = gate.reduce();
	ASSERT_EQ(all.status, Status::ok);
	EXPECT_EQ(all.threshold->earliest, 21);
	EXPECT_EQ(all.threshold->latest, 50);
	EXPECT_EQ(all.second_latest->earliest, 16);
	EXPECT_EQ(all.second_latest->latest, 23);
	EXPECT_EQ(all.candidates.size(), 2u);
	EXPECT_FALSE(all.single_rank_limit_ns);
	gate.plan.predicate = v1::ANY;
	gate.plan.quorum = 1;
	auto any = gate.reduce();
	ASSERT_EQ(any.status, Status::ok);
	EXPECT_EQ(any.threshold->earliest, 5);
	EXPECT_EQ(any.threshold->latest, 15);
	EXPECT_EQ(any.candidates.size(), 2u);
	gate.plan.predicate = v1::QUORUM;
	gate.plan.quorum = 2;
	auto quorum = gate.reduce();
	ASSERT_EQ(quorum.status, Status::ok);
	EXPECT_EQ(quorum.threshold->earliest, 10);
	EXPECT_EQ(quorum.threshold->latest, 20);
	EXPECT_EQ(quorum.candidates.size(), 3u);
	EXPECT_FALSE(quorum.single_rank_limit_ns);
	gate.plan.quorum = 5;
	EXPECT_EQ(gate.reduce().status, Status::invalid_plan);
}

TEST(CollectiveReduction, KthBoundsMatchIndependentSortedValuesForSeededIntervals) {
	std::mt19937 random(20261230);
	for (int pass = 0; pass < 35; ++pass) {
		Gate gate(271 + random() % 300, 9 + random() % 220);
		gate.plan.predicate = v1::QUORUM;
		gate.plan.quorum = 1 + random() % gate.plan.required.size();
		std::vector<int64_t> lower, upper;
		for (auto& page : gate.pages)
			for (auto& m : page.members) {
				lower.push_back(static_cast<int64_t>(random() % 127) - 63);
				upper.push_back(lower.back() + random() % 10);
				Gate::stamp(m, lower.back(), upper.back());
			}
		std::ranges::sort(lower);
		std::ranges::sort(upper);
		std::shuffle(gate.pages.begin(), gate.pages.end(), random);
		auto result = gate.reduce();
		ASSERT_EQ(result.status, Status::ok);
		EXPECT_EQ(result.threshold->earliest, lower.at(gate.plan.quorum - 1));
		EXPECT_EQ(result.threshold->latest, upper.at(gate.plan.quorum - 1));
	}
}

TEST(CollectiveReduction, MalformedRanksInterruptedInputAndByteCeilingsAreFailClosed) {
	Gate gate(10);
	SolveBudget budget;
	std::stop_source cancel;
	budget.stop = cancel.get_token();
	cancel.request_stop();
	EXPECT_EQ(gate.reduce(budget).status, Status::interrupted);
	budget = {};
	budget.max_input_bytes = 17;
	EXPECT_EQ(gate.reduce(budget).status, Status::incomplete);
	Gate::stamp(gate.pages[0].members[1], 2, 1);
	EXPECT_EQ(gate.reduce().status, Status::invalid_plan);
	Gate::stamp(gate.pages[0].members[1], INT64_MIN, INT64_MIN);
	gate.plan.required[3] = gate.plan.required[0];
	EXPECT_EQ(gate.reduce().status, Status::invalid_plan);
}

TEST(CollectiveReduction, K22InventoryPagesEnforceDeviceLimitAndCrossPageIdentity) {
	std::vector<DeviceSource> sources;
	for (size_t i = 0; i < 1024; ++i) {
		auto suffix = std::to_string(i);
		sources.push_back({"attempt", "host-" + std::to_string(i / 8), "device-" + suffix, 4,
		                   "source-" + suffix, 5, "owner-" + suffix});
	}
	for (size_t n : {255, 256, 257, 1024}) {
		auto result = partition_inventory(std::span(sources).first(n), {});
		ASSERT_EQ(result.status, Status::ok);
		EXPECT_EQ(result.pages.size(), (n + 255) / 256);
		size_t seen = 0;
		for (auto& page : result.pages) {
			EXPECT_LE(page.size(), 256u);
			seen += page.size();
		}
		EXPECT_EQ(seen, n);
	}
	sources.back().source = sources.front().attestor;
	EXPECT_EQ(partition_inventory(sources, {}).status, Status::mismatch);
	sources.resize(257);
	for (auto& source : sources) {
		source.host = "gpu-owner";
		source.physical_device = "same-physical-device";
		source.physical_generation = 3;
	}
	EXPECT_EQ(partition_inventory(sources, {}).status, Status::incomplete);
}

TEST(CollectiveReduction, KeepsPhysicalOwnersTogetherAndRejectsCrossPageGenerationAndContextConflicts) {
	std::vector<DeviceSource> registrations;
	for (size_t i = 0; i < 257; ++i) {
		const auto suffix = std::to_string(i);
		registrations.push_back(
		        {"job", "node", "gpu-" + suffix, 1, "activity-" + suffix, 1, "attestor-" + suffix});
	}
	auto& first = registrations.front();
	auto& last = registrations.back();
	for (auto* source : {&first, &last}) {
		source->physical_device = "z-card";
		source->physical_generation = 7;
		source->contexts = {8};
		source->sharing = "shared";
		source->owner_begin_ns = 10;
		source->owner_end_ns = 20;
	}
	EXPECT_EQ(partition_inventory(registrations, {}).status, Status::mismatch);
	last.owner_begin_ns = 20;
	last.owner_end_ns = 30;
	const auto packed = partition_inventory(registrations, {});
	ASSERT_EQ(packed.status, Status::ok);
	ASSERT_EQ(packed.pages.size(), 2u);
	EXPECT_EQ(packed.pages.back(), (std::vector<size_t>{0, 256}));
	last.physical_generation++;
	EXPECT_EQ(partition_inventory(registrations, {}).status, Status::mismatch);
	last.physical_generation--;
	SolveBudget limits;
	limits.max_input_bytes = 32;
	EXPECT_EQ(partition_inventory(registrations, limits).status, Status::incomplete);
	std::stop_source cancelled;
	limits.stop = cancelled.get_token();
	cancelled.request_stop();
	EXPECT_EQ(partition_inventory(registrations, limits).status, Status::interrupted);
}

TEST(CollectiveReduction, ShadowCrossChecksOriginalSummaryAndRejectsFalseCertainty) {
	Gate gate(257);
	v1::AggregateNode node;
	node.set_aggregate_id(gate.plan.cut_digest);
	node.set_predicate(v1::ALL);
	node.set_complete(true);
	node.set_ready_bitmap(std::string(32, '\xff') + '\x01');
	v1::CollectiveActivity required;
	for (auto& page : gate.pages)
		for (auto& member : page.members) {
			required.add_members(member.rank());
			node.add_latest_ranks(member.rank());
			*node.add_members() = member;
		}
	node.set_required_member_digest(sha256_hex(required.SerializeAsString()));
	node.set_maximum_ready_ns(100);
	node.set_second_ready_ns(100);
	node.set_upper_ready_ns(100);
	node.set_second_upper_ns(100);
	EXPECT_EQ(check_collective(node, {}), Status::ok);
	node.mutable_latest_ranks()->RemoveLast();
	EXPECT_EQ(check_collective(node, {}), Status::mismatch);
	node.set_predicate(v1::ANY);
	EXPECT_EQ(check_collective(node, {}), Status::unsupported_gate);
}
}  // namespace
}  // namespace etrace::causality::partition
