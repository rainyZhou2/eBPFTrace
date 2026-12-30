#include <gtest/gtest.h>

#include <algorithm>
#include "causality/manifest.h"
#include "causality/solver_policy.h"
#include "platform/digest.h"
#include "recorder/validate.h"
#include "toolkit/paged_facts.h"
#include "toolkit/replay_service.h"

namespace etrace::toolkit {
namespace {
using namespace causality;
namespace f = causality::v1;

f::Event item(uint64_t sequence, const std::string& source = "thread") {
	f::Event event;
	event.mutable_id()->set_sequence(sequence);
	event.mutable_id()->set_source_instance(source);
	event.set_schema_version(1);
	event.set_job_id("job");
	event.set_host_id("host");
	event.set_provider("linux");
	auto stamp = [](f::ClockStamp& at, uint64_t ns) {
		at.set_domain("monotonic");
		at.set_calibration_epoch(1);
		at.set_raw_ns(ns);
		at.set_normalized_ns(ns);
		at.set_uncertainty_ns(0);
	};
	stamp(*event.mutable_stamp(), sequence * 10);
	auto& execution = *event.mutable_execution();
	stamp(*execution.mutable_end(), sequence * 10 + 10);
	execution.set_kind(f::RESOURCE_SERVICE);
	execution.set_predecessors_complete(true);
	auto& fence = *event.add_resources();
	fence.set_kind("execution_fence");
	fence.set_scope("host");
	fence.set_opaque_id(source);
	fence.set_generation(1);
	if (sequence > 1) {
		auto& dep = *event.add_dependencies();
		*dep.mutable_prerequisite() = event.id();
		dep.mutable_prerequisite()->set_sequence(sequence - 1);
		*dep.mutable_resource() = fence;
		dep.set_relation(f::EXECUTION_ORDER);
	}
	return event;
}

TEST(PagedFacts, RejectsConflictingDuplicatesAndKeepsEqualRetries) {
	PagedFacts conflict("tenant", "job", {});
	conflict.add(item(1), "a");
	conflict.add(item(1), "b");
	EXPECT_THROW(conflict.seal(), InvalidInput);
	EXPECT_THROW(conflict.windows(false), InvalidInput);
	PagedFacts facts("tenant", "job", {});
	facts.add(item(1));
	facts.add(item(1));
	facts.seal(item(1).id());
	EXPECT_EQ(facts.duplicates(), 1u);
	EXPECT_EQ(facts.manifest().unique_events(), 1u);
	EXPECT_THROW(facts.add(item(2)), InvalidInput);
}

TEST(PagedFacts, ConflictingRetryAcrossSpillRunsCannotPublish) {
	PagedFacts conflict("tenant", "job", {});
	for (uint64_t i = 50000; i; --i)
		conflict.add(item(i));
	auto retry = item(1);
	retry.set_flags(1);
	conflict.add(std::move(retry));
	EXPECT_THROW(conflict.seal(item(1).id()), InvalidInput);
	EXPECT_THROW(conflict.windows(false), InvalidInput);
	EXPECT_TRUE(conflict.manifest().root_digest().empty());
}

TEST(PagedFacts, SmallWindowsMatchDirectDerivationAndAreOrderIndependent) {
	std::vector<f::FactBatch> batches(1);
	PagedFacts forward("tenant", "job", {}), reverse("tenant", "job", {});
	for (int i = 1; i <= 10; ++i) {
		*batches.front().add_events() = item(i);
		forward.add(item(i));
		reverse.add(item(11 - i));
	}
	const auto target = item(10).id();
	forward.seal(target);
	reverse.seal(target);
	const auto expected = build_windows(batches, "tenant", "job", target).front().SerializeAsString();
	EXPECT_EQ(forward.windows(false).front().SerializeAsString(), expected);
	EXPECT_EQ(reverse.windows(false).front().SerializeAsString(), expected);
	EXPECT_EQ(forward.manifest().root_digest(), reverse.manifest().root_digest());
	EXPECT_EQ(forward.manifest().spilled_bytes(), 0u);
	EXPECT_THROW(forward.windows(false), InvalidInput);
}

TEST(PagedFacts, DenseEventsAreReadableAcrossPageAndWindowBoundaries) {
	constexpr int count = 15000;
	std::vector<f::FactBatch> batches(1);
	PagedFacts facts("tenant", "job", {});
	for (int i = 1; i <= count; ++i) {
		auto event = item(i);
		for (int j = 1; j < 32; ++j) {
			auto& resource = *event.add_resources();
			resource.set_kind("gpu");
			resource.set_scope("host");
			resource.set_opaque_id(std::to_string(j));
			resource.set_generation(1);
		}
		*batches.front().add_events() = event;
		facts.add(std::move(event));
	}
	const auto target = item(count).id();
	auto check = [&](const std::vector<f::WindowInput>& windows) {
		ASSERT_EQ(windows.size(), 1u);
		const auto& window = windows.front();
		EXPECT_TRUE(window.truncated());
		EXPECT_TRUE(window.targeted_slice());
		EXPECT_LT(window.events_size(), count);
		ASSERT_GT(window.events_size(), 0);
		EXPECT_EQ(window.events(window.events_size() - 1).id().sequence(), count);
		f::WindowInput decoded;
		ASSERT_NO_THROW(recorder::validation::parse(decoded, window.SerializeAsString()));
		EXPECT_TRUE(verify_manifest(decoded));
	};
	check(build_windows(batches, "tenant", "job", target));
	facts.seal(target);
	EXPECT_EQ(facts.manifest().unique_events(), count);
	EXPECT_GT(facts.manifest().leaves_size(), 1);
	check(facts.windows(false));
}

TEST(PagedFacts, FixedServiceFoldRequiresClosedBoundaries) {
	SolveBudget budget;
	budget.max_events = 8;
	PagedFacts fixed("tenant", "job", budget), mixed("tenant", "job", budget);
	std::vector<f::FactBatch> batches(1);
	for (int i = 24; i >= 1; --i) {
		auto event = item(i);
		*batches.front().add_events() = event;
		fixed.add(event);
		if (i == 11)
			event.set_replay_release_ns(1);
		mixed.add(std::move(event));
	}
	const auto target = item(24).id();
	for (auto* facts : {&fixed, &mixed}) {
		facts->seal(target);
		const auto out = facts->windows(false);
		ASSERT_EQ(out.size(), 1u);
		EXPECT_TRUE(out.front().truncated());
		EXPECT_TRUE(out.front().targeted_slice());
		EXPECT_TRUE(verify_manifest(out.front()));
		EXPECT_LE(out.front().events_size(), 8);
		EXPECT_EQ(facts->manifest().leaves_size(), 3);
		EXPECT_GT(facts->manifest().spilled_bytes(), 0u);
		EXPECT_FALSE(replay(out.front()).critical_path().duration().has_upper_ns());
	}
	EXPECT_FALSE(mixed.folded());
	ASSERT_TRUE(fixed.folded());
	const auto reference = replay(build_windows(batches, "tenant", "job", target).front());
	EXPECT_EQ(reference.critical_path().duration().upper_ns(), 240u);
	EXPECT_EQ(reference.critical_path().duration().SerializeAsString(),
	          fixed.folded()->critical_path().duration().SerializeAsString());
}

TEST(PagedFacts, LateRankReusesOnlyMatchingSourceIndicesAndRecomputesClosure) {
	SolveBudget budget;
	budget.max_events = 8;
	const auto target = item(8, "rank-a").id();
	auto fill = [&](PagedFacts& facts, std::string ranks, bool link = false) {
		for (char rank : ranks) {
			for (int i = 1; i <= 8; ++i) {
				auto event = item(i, std::string("rank-") + rank);
				event.mutable_execution()->set_kind(f::CPU_EXECUTION);
				if (link && rank == 'e')
					event.mutable_resources(0)->set_opaque_id("rank-a");
				facts.add(std::move(event));
			}
		}
		facts.seal(target);
	};
	PagedFacts initial("tenant", "job", budget);
	fill(initial, "dcab");
	const auto first = initial.windows(false);
	ASSERT_EQ(first.size(), 1u);
	EXPECT_EQ(initial.manifest().closed_selections(), 1u);
	EXPECT_FALSE(first.front().truncated());
	EXPECT_EQ(first.front().events_size(), 8);
	PagedFacts late("tenant", "job", budget), full("tenant", "job", budget);
	fill(late, "ecbad");
	fill(full, "abcde");
	const auto revised = late.windows(false, initial.manifest());
	const auto rebuilt = full.windows(false);
	EXPECT_EQ(late.manifest().reused_indices(), 4u);
	EXPECT_EQ(late.manifest().changed_rows(), 8u);
	EXPECT_EQ(late.manifest().root_digest(), full.manifest().root_digest());
	EXPECT_NE(late.manifest().root_digest(), initial.manifest().root_digest());
	EXPECT_EQ(revised.at(0).SerializeAsString(), rebuilt.at(0).SerializeAsString());
	EXPECT_EQ(replay(revised.at(0)).SerializeAsString(), replay(rebuilt.at(0)).SerializeAsString());
	PagedFacts competing("tenant", "job", budget);
	fill(competing, "abcde", true);
	EXPECT_TRUE(competing.windows(false, initial.manifest()).front().truncated());
	EXPECT_EQ(competing.manifest().closed_selections(), 0u);
	EXPECT_EQ(competing.manifest().reused_indices(), 4u);
	auto corrupt = initial.manifest();
	corrupt.mutable_leaves(0)->set_source_index("bad-index");
	PagedFacts repaired("tenant", "job", budget);
	fill(repaired, "abcde");
	EXPECT_EQ(repaired.windows(false, corrupt).front().SerializeAsString(), rebuilt.at(0).SerializeAsString());
	EXPECT_EQ(repaired.manifest().reused_indices(), 0u);
	PagedFacts changed("tenant", "job", budget);
	fill(changed, "abcdef");
	EXPECT_FALSE(changed.windows(false, initial.manifest()).front().truncated());
	EXPECT_EQ(changed.manifest().reused_indices(), 0u);
	PagedFacts generation("tenant", "job", budget, sha256_hex("new inventory"));
	fill(generation, "abcde");
	EXPECT_FALSE(generation.windows(false, initial.manifest()).front().truncated());
	EXPECT_EQ(generation.manifest().reused_indices(), 0u);
}

TEST(PagedFacts, DeviceOwnersAndMembershipDigestsRespectIndependentPolicyLimits) {
	SolveBudget budget;
	for (size_t i = 0; i < 257; ++i) {
		auto n = std::to_string(i);
		budget.device_sources.push_back(
		        {"job", i ? "remote" : "host", "device-" + n, 1, "source-" + n, 2, "attestor-" + n});
		budget.trusted_memberships.push_back(sha256_hex(n));
	}
	auto member = item(1, "groups");
	member.mutable_group_membership()->set_digest(budget.trusted_memberships.back());
	PagedFacts local("tenant", "job", budget);
	local.add(item(1));
	local.add(member);
	local.seal(item(1).id());
	auto window = local.windows(false).at(0);
	EXPECT_TRUE(verify_manifest(window));
	EXPECT_EQ(local.manifest().device_pages(), 2u);
	EXPECT_EQ(local.manifest().indexed_memberships(), 257u);
	ASSERT_EQ(window.solver_policy().devices_size(), 1);
	EXPECT_EQ(window.solver_policy().devices(0).host(), "host");
	ASSERT_EQ(window.solver_policy().trusted_memberships_size(), 1);
	EXPECT_EQ(window.solver_policy().trusted_memberships(0), member.group_membership().digest());
	auto initial = budget;
	EXPECT_TRUE(restore_solver_policy(window, initial));
	window.clear_manifest();
	pin_solver_policy(window, budget);
	EXPECT_FALSE(restore_solver_policy(window, initial));

	for (auto& source : budget.device_sources)
		source.host = "host";
	PagedFacts overflow("tenant", "job", budget);
	overflow.add(item(1));
	overflow.seal(item(1).id());
	const auto partial = overflow.windows(false).at(0);
	EXPECT_TRUE(partial.truncated());
	EXPECT_TRUE(partial.solver_policy().devices().empty());
	ASSERT_FALSE(overflow.manifest().gaps().empty());
	EXPECT_EQ(overflow.manifest().gaps(0), "device_registry_limit");
	budget.device_sources.back().source = budget.device_sources.front().attestor;
	EXPECT_THROW(PagedFacts("tenant", "job", budget), InvalidInput);
}

TEST(PagedFacts, CancellationAndUnrepresentableEventsDoNotPublishResults) {
	std::stop_source cancel;
	SolveBudget budget;
	budget.stop = cancel.get_token();
	PagedFacts facts("tenant", "job", budget);
	facts.add(item(1));
	cancel.request_stop();
	EXPECT_THROW(facts.seal(item(1).id()), Cancelled);
	EXPECT_TRUE(facts.manifest().root_digest().empty());
	PagedFacts huge("tenant", "job", {});
	auto too_large = item(1);
	too_large.set_capture_ref(std::string(65537, 'x'));
	EXPECT_THROW(huge.add(too_large), Limit);
	EXPECT_TRUE(huge.manifest().root_digest().empty());
}

TEST(PagedFacts, SegmentSplitAtPhysicalPageBoundaryRetainsBothProofs) {
	SolveBudget budget;
	budget.max_events = 8;
	PagedFacts pages("tenant", "job", budget);
	for (auto source : {"a", "b", "c"})
		for (int i = 1; i <= 5; ++i)
			pages.add(item(i, source));
	pages.seal(item(5, "b").id());
	const auto result = pages.windows(false);
	ASSERT_EQ(result.size(), 1u);
	EXPECT_FALSE(result.front().truncated());
	EXPECT_EQ(result.front().events_size(), 5);
	EXPECT_EQ(pages.manifest().closed_selections(), 1u);
	ASSERT_EQ(pages.manifest().selections_size(), 1);
	EXPECT_EQ(pages.manifest().selections(0).consulted_pages_size(), 2);
	EXPECT_EQ(pages.manifest().leaves(0).begin_ns(), 10);
	EXPECT_EQ(pages.manifest().leaves(1).end_ns(), 60);
}

TEST(PagedFacts, LocalFallbackPrefersTransitivePredecessorsAcrossPageCuts) {
	SolveBudget budget;
	budget.max_events = 8;
	PagedFacts pages("tenant", "job", budget);
	for (int i = 24; i > 0; --i)
		pages.add(item(i));
	pages.seal(item(18).id());
	const auto result = pages.windows(true);
	ASSERT_EQ(result.size(), 1u);
	const auto& local = result.front();
	EXPECT_TRUE(local.truncated());
	EXPECT_TRUE(local.targeted_slice());
	ASSERT_EQ(local.events_size(), 8);
	for (int i = 0; i < 8; ++i)
		EXPECT_EQ(local.events(i).id().sequence(), i + 11u);
	EXPECT_EQ(pages.manifest().selections(0).consulted_pages_size(), 2);
	EXPECT_EQ(pages.manifest().selections(0).omitted_pages_size(), 1);
}

TEST(PagedFacts, PartialImpactUsesResourcePageAndRetrievesGapContext) {
	SolveBudget budget;
	budget.max_events = 4;
	PagedFacts pages("tenant", "job", budget);
	for (int i = 1; i <= 4; ++i) {
		pages.add(item(i, "a"));
		pages.add(item(i, "b"));
		pages.add(item(i, "c"));
	}
	auto gap = item(1, "loss");
	gap.mutable_gap()->set_affected_source("c");
	pages.add(gap);
	f::ImpactFilter filter;
	*filter.mutable_resource() = item(1, "c").resources(0);
	pages.seal({}, &filter);
	const auto result = pages.windows(false);
	ASSERT_EQ(result.size(), 1u);
	EXPECT_TRUE(result.front().truncated());
	EXPECT_EQ(result.front().target().source_instance(), "c");
	EXPECT_TRUE(std::ranges::any_of(result.front().events(), [](const auto& event) { return event.has_gap(); }));
	ASSERT_EQ(pages.manifest().selections_size(), 1);
	const auto& selection = pages.manifest().selections(0);
	EXPECT_EQ(selection.target_page(), 2u);
	EXPECT_TRUE(selection.local_slice());
	EXPECT_EQ(selection.omitted_pages_size(), 2);
}
}  // namespace
}  // namespace etrace::toolkit
