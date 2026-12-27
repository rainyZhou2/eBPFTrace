#include <gtest/gtest.h>

#include <algorithm>
#include <string>

#include "causality/engine.h"
#include "causality/impact.h"
#include "causality/incremental.h"
#include "core/causality/facts.h"

namespace etrace::causality {
namespace {

using IO = v1::StorageIO;

struct StorageTrace {
	v1::WindowInput input;

	StorageTrace() {
		input.set_tenant("tenant");
		input.set_job_id("job");
		input.set_begin_ns(0);
		input.set_end_ns(1000);
		input.set_revision(1);
	}

	static v1::Identity identity(const std::string& kind, const std::string& value, const std::string& scope) {
		v1::Identity id;
		id.set_kind(kind);
		id.set_scope(scope);
		id.set_opaque_id(value);
		id.set_generation(1);
		return id;
	}

	v1::Event& add(IO::Phase phase, uint64_t time, const std::string& fragment = {}) {
		auto& event = *input.add_events();
		event.set_job_id(input.job_id());
		event.set_host_id(fragment.empty() ? "trainer" : "node" + fragment);
		event.set_schema_version(1);
		event.set_contract_revision(1);
		event.set_provider("etrace-storage");
		event.set_point_predecessors_complete(true);
		event.mutable_id()->set_source_instance("io" + std::to_string(input.events_size()));
		event.mutable_id()->set_sequence(1);
		auto& stamp = *event.mutable_stamp();
		stamp.set_domain("monotonic");
		stamp.set_raw_ns(time);
		stamp.set_normalized_ns(time);
		stamp.set_uncertainty_ns(0);
		stamp.set_calibration_epoch(1);
		auto& io = *event.mutable_storage_io();
		io.set_phase(phase);
		io.set_request_id("request");
		io.set_attempt(1);
		io.set_checkpoint_id("checkpoint");
		io.set_commit_generation(1);
		io.set_future_id("future");
		io.set_shard_id("shard");
		io.set_cluster("cluster");
		io.set_placement_version("placement");
		io.set_snapshot_ref("snapshot");
		io.set_valid_until_ns(1000);
		io.set_length(4096);
		io.set_outcome(v1::SATISFIED);
		if (!fragment.empty()) {
			io.set_fragment_id(fragment);
			io.set_actual_hit(true);
			*io.mutable_device() = identity("nvme", "disk" + fragment, event.host_id());
			*io.mutable_target() = identity("storage_target", "target" + fragment, event.host_id());
			*event.add_resources() = io.device();
			*event.add_resources() = io.target();
		}
		if (phase == IO::DEVICE_SERVICE) {
			*io.mutable_end() = stamp;
			stamp.set_raw_ns(0);
			stamp.set_normalized_ns(0);
		}
		if (phase == IO::COMMIT || phase == IO::REPLICA_ACK)
			*event.add_resources() = identity("checkpoint_shard", "shard", "job");
		if (phase == IO::COMMIT || phase == IO::CONSUME)
			*event.add_resources() = identity("checkpoint_future", "future", "job");
		if (phase == IO::COMMIT) {
			io.set_acknowledgement(v1::ALL);
			io.set_required(1);
		}
		if (phase == IO::CONSUME)
			io.set_joined(true);
		*input.mutable_target() = event.id();
		return event;
	}

	v1::Event& replica(const std::string& fragment, uint64_t finish) {
		auto& device = add(IO::DEVICE_SERVICE, finish, fragment);
		auto& ack = add(IO::REPLICA_ACK, finish + 1, fragment);
		*ack.mutable_storage_io()->add_accepted() = device.id();
		return ack;
	}

	void join(const v1::Event& ack) {
		auto& commit = add(IO::COMMIT, 120);
		*commit.mutable_storage_io()->add_accepted() = ack.id();
		auto& consume = add(IO::CONSUME, 125);
		*consume.mutable_storage_io()->add_accepted() = commit.id();
	}

	void object() {
		for (auto& event : *input.mutable_events()) {
			auto& io = *event.mutable_storage_io();
			io.set_object_token("token");
			io.set_bucket_token("bucket");
			io.set_version_id("v1");
			io.set_upload_id("upload");
			io.set_part_no(1);
		}
	}
};

TEST(StorageIO, ReverseQueryTracksOnlyJoinedHitAtRequestedGeneration) {
	StorageTrace trace;
	auto& bypass = trace.replica("a", 100);
	trace.join(trace.replica("b", 80));
	v1::ImpactFilter filter;
	filter.set_input_cutoff_ns(1100);
	filter.set_include_exposures(true);
	*filter.mutable_resource() = trace.input.events(2).storage_io().device();
	trace.input.clear_target();
	auto report = solve_impact(trace.input, filter, {});
	ASSERT_EQ(report.impact_summary().targets_size(), 1);
	const auto& match = report.impact_summary().targets(0);
	EXPECT_EQ(match.strongest_claim(), "L1");
	EXPECT_EQ(match.witness_refs_size(), 4);
	EXPECT_EQ(match.target().source_instance(), "io6");
	filter.mutable_resource()->set_generation(2);
	EXPECT_TRUE(solve_impact(trace.input, filter, {}).impact_summary().targets().empty());
	*filter.mutable_resource() = bypass.storage_io().device();
	report = solve_impact(trace.input, filter, {});
	ASSERT_EQ(report.impact_summary().targets_size(), 1);
	EXPECT_EQ(report.impact_summary().targets(0).strongest_claim(), "L0");
	filter.set_include_exposures(false);
	EXPECT_TRUE(solve_impact(trace.input, filter, {}).impact_summary().targets().empty());
	*filter.mutable_resource() = trace.input.events(2).storage_io().device();
	trace.input.set_truncated(true);
	report = solve_impact(trace.input, filter, {});
	EXPECT_TRUE(report.impact_summary().targets().empty());
	EXPECT_EQ(report.status(), "PARTIAL");
}

TEST(StorageIO, FollowsOnlySuccessfulAcceptedAttemptAndGeneration) {
	StorageTrace trace;
	auto& unused = trace.replica("loser", 110);
	unused.mutable_storage_io()->set_outcome(v1::ERROR);
	trace.join(trace.replica("winner", 70));
	auto report = solve(trace.input);
	ASSERT_EQ(report.edges_size(), 3);
	EXPECT_EQ(report.critical_path().duration().upper_ns(), 70U);
	ASSERT_EQ(report.root_candidates_size(), 1);
	EXPECT_EQ(key(report.root_candidates(0)), key(trace.input.events(2).id()));
	for (int i = 0; i < 6; ++i) {
		auto copy = trace.input;
		auto& device = *copy.mutable_events(2)->mutable_storage_io();
		switch (i) {
			case 0:
				device.set_actual_hit(false);
				break;
			case 1:
				device.mutable_device()->set_generation(2);
				break;
			case 2:
				device.set_attempt(2);
				break;
			case 3:
				device.set_snapshot_ref("older");
				break;
			case 4:
				device.set_valid_until_ns(60);
				break;
			case 5:
				device.set_offset(UINT64_MAX);
				break;
		}
		const auto partial = solve(copy);
		EXPECT_NE(partial.status(), "COMPLETE");
		EXPECT_TRUE(partial.root_candidates().empty());
		EXPECT_FALSE(partial.critical_path().duration().has_upper_ns());
	}
}

TEST(StorageIO, AsyncDoesNotCreateAnUnobservedJoinAndAnyExcludesLoser) {
	StorageTrace trace;
	trace.replica("slow", 100);
	trace.join(trace.replica("first", 60));
	trace.input.mutable_events(4)->mutable_storage_io()->set_acknowledgement(v1::ANY);
	const auto winner = solve(trace.input);
	EXPECT_EQ(winner.critical_path().duration().upper_ns(), 60U);
	trace.input.mutable_events(5)->mutable_storage_io()->set_joined(false);
	auto async = solve(trace.input);
	EXPECT_EQ(async.status(), "PARTIAL");
	EXPECT_TRUE(async.edges().empty());
	EXPECT_TRUE(async.root_candidates().empty());
}

TEST(StorageIO, EcCommitRequiresIndependentAcceptedFragmentsAndExactObjectVersion) {
	StorageTrace trace;
	auto& first = trace.replica("a", 80);
	trace.join(trace.replica("b", 100));
	trace.object();
	auto& commit = *trace.input.mutable_events(4)->mutable_storage_io();
	commit.set_acknowledgement(v1::QUORUM);
	commit.set_required(2);
	*commit.add_accepted() = first.id();
	auto report = solve(trace.input);
	ASSERT_EQ(report.edges_size(), 5);
	EXPECT_EQ(report.critical_path().duration().upper_ns(), 100U);
	for (int i = 0; i < 5; ++i) {
		auto copy = trace.input;
		auto& replica = *copy.mutable_events(1)->mutable_storage_io();
		switch (i) {
			case 0:
				replica.clear_version_id();
				break;
			case 1:
				replica.set_bucket_token("other");
				break;
			case 2:
				replica.set_part_no(2);
				break;
			case 3:
				replica.set_fragment_id("b");
				break;
			case 4:
				replica.set_outcome(v1::TIMED_OUT);
				break;
		}
		auto partial = solve(copy);
		EXPECT_NE(partial.status(), "COMPLETE");
		EXPECT_TRUE(partial.root_candidates().empty());
		EXPECT_FALSE(partial.critical_path().duration().has_upper_ns());
	}
}

TEST(StorageIO, MultipartCommitRequiresCompleteNonoverlappingPartRanges) {
	StorageTrace trace;
	auto& first = trace.replica("a", 70);
	trace.join(trace.replica("b", 90));
	trace.object();
	for (int i = 2; i < 4; ++i) {
		auto* part = trace.input.mutable_events(i)->mutable_storage_io();
		part->set_part_no(2);
		part->set_offset(4096);
		part->set_request_id("second");
	}
	for (int i = 4; i < 6; ++i) {
		auto* metadata = trace.input.mutable_events(i)->mutable_storage_io();
		metadata->clear_part_no();
		metadata->set_length(8192);
	}
	auto& commit = *trace.input.mutable_events(4)->mutable_storage_io();
	commit.set_required(2);
	*commit.add_accepted() = first.id();
	const auto valid = solve(trace.input);
	ASSERT_EQ(valid.critical_path().duration().upper_ns(), 90U);
	EXPECT_EQ(valid.edges_size(), 5);
	for (int i = 2; i < 4; ++i)
		trace.input.mutable_events(i)->mutable_storage_io()->set_offset(2048);
	const auto overlap = solve(trace.input);
	EXPECT_EQ(overlap.status(), "PARTIAL");
	EXPECT_TRUE(overlap.root_candidates().empty());
}

TEST(StorageIO, CheckpointOverlapUsesCriticalPathNotSum) {
	IncrementalDag dag({{100, {}}, {70, {}}, {60, {}}, {0, {0, 1, 2}}, {80, {}}, {0, {3, 4}}, {20, {5}}}, 6);
	EXPECT_EQ(dag.duration(), 120U);
	EXPECT_EQ(dag.replay({{0, 50}}), 100U);
}

}  // namespace
}  // namespace etrace::causality
