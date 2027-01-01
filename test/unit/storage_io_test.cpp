#include <gtest/gtest.h>

#include <algorithm>
#include <string>

#include "analysis/storage_io.h"
#include "causality/engine.h"
#include "causality/impact.h"
#include "causality/incremental.h"
#include "core/causality/facts.h"
#include "platform/digest.h"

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

TEST(StorageIO, RetriedQueuePreservesFailureAndDispatch) {
	StorageTrace trace;
	auto& queued = trace.add(IO::DEVICE_QUEUE, 5, "a");
	auto& failed = trace.add(IO::DEVICE_SERVICE, 40, "a");
	auto& retry = trace.add(IO::DEVICE_QUEUE, 50, "a");
	auto& service = trace.add(IO::DEVICE_SERVICE, 80, "a");
	auto request = StorageTrace::identity("storage_request", "request", "job");
	auto dispatch = [&](v1::Event& queue, v1::Event& io, uint64_t at, uint64_t attempt) {
		for (auto* event : {&queue, &io}) {
			event->mutable_storage_io()->set_io_id(queue.id().source_instance());
			event->mutable_storage_io()->set_attempt(attempt);
			*event->add_resources() = request;
		}
		io.mutable_stamp()->set_raw_ns(at);
		io.mutable_stamp()->set_normalized_ns(at);
		*queue.mutable_storage_io()->mutable_end() = io.stamp();
		*io.mutable_storage_io()->add_accepted() = queue.id();
	};
	dispatch(queued, failed, 10, 1);
	dispatch(retry, service, 60, 2);
	failed.mutable_storage_io()->set_outcome(v1::TIMED_OUT);
	*retry.mutable_storage_io()->mutable_retry_after() = failed.id();
	retry.mutable_storage_io()->set_backoff_ns(10);
	v1::Diagnosis diagnosis;
	Window window(trace.input, {}, diagnosis);
	std::set<std::string> reasons;
	for (auto* event : {&failed, &retry, &service})
		EXPECT_EQ(storage_dependencies(window, *event, reasons).size(), 1U);
	EXPECT_FALSE(reasons.contains("missing_prerequisite"));
	retry.mutable_storage_io()->set_backoff_ns(11);
	EXPECT_TRUE(storage_dependencies(window, retry, reasons).empty());
	retry.mutable_storage_io()->set_backoff_ns(10);
	queued.mutable_storage_io()->set_io_id("wrong");
	EXPECT_TRUE(storage_dependencies(window, retry, reasons).empty());
}

TEST(StorageIO, SplitServicesRequireContiguousSuccessfulExtentsAndBarrier) {
	StorageTrace trace;
	auto& first = trace.add(IO::DEVICE_SERVICE, 50, "a");
	auto& second = trace.add(IO::DEVICE_SERVICE, 80, "a");
	auto& ack = trace.add(IO::REPLICA_ACK, 95, "a");
	for (auto* e : {&first, &second}) {
		auto& io = *e->mutable_storage_io();
		io.set_io_id(e->id().source_instance());
		auto& part = *io.add_extents();
		part.set_offset(e == &first ? 0 : 2048);
		part.set_length(2048);
		part.set_request_id("request");
		part.set_attempt(1);
		*ack.mutable_storage_io()->add_accepted() = e->id();
	}
	trace.join(ack);
	EXPECT_EQ(solve(trace.input).status(), "COMPLETE");
	second.mutable_storage_io()->mutable_extents(0)->set_offset(2047);
	EXPECT_NE(solve(trace.input).status(), "COMPLETE");
	second.mutable_storage_io()->mutable_extents(0)->set_offset(2048);
	ack.mutable_storage_io()->set_buffered(true);
	EXPECT_NE(solve(trace.input).status(), "COMPLETE");
}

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

TEST(StorageIO, ReplayPreservesMeasuredBackoffForEveryRetriedReplica) {
	StorageTrace trace;
	auto branch = [&](const std::string& fragment, int finish) -> v1::Event& {
		auto& queue = trace.add(IO::DEVICE_QUEUE, 0, fragment);
		auto& failed = trace.add(IO::DEVICE_SERVICE, 15, fragment);
		auto& retry = trace.add(IO::DEVICE_QUEUE, 20, fragment);
		auto& service = trace.add(IO::DEVICE_SERVICE, finish, fragment);
		auto& ack = trace.add(IO::REPLICA_ACK, finish + 1, fragment);
		for (auto* e : {&retry, &service, &ack})
			e->mutable_storage_io()->set_attempt(2);
		auto dispatch = [](v1::Event& q, v1::Event& work, int at) {
			work.mutable_stamp()->set_raw_ns(at);
			work.mutable_stamp()->set_normalized_ns(at);
			*q.mutable_storage_io()->mutable_end() = work.stamp();
			for (auto* e : {&q, &work})
				e->mutable_storage_io()->set_io_id(q.id().source_instance());
			*work.mutable_storage_io()->add_accepted() = q.id();
		};
		dispatch(queue, failed, 5);
		dispatch(retry, service, 25);
		for (auto* e : {&failed, &retry})
			*e->add_resources() = StorageTrace::identity("storage_request", "request", "job");
		failed.mutable_storage_io()->set_outcome(v1::TIMED_OUT);
		*retry.mutable_storage_io()->mutable_retry_after() = failed.id();
		retry.mutable_storage_io()->set_backoff_ns(5);
		*ack.mutable_storage_io()->add_accepted() = service.id();
		return ack;
	};
	auto& other = branch("other", 100);
	auto& first = branch("first", 60);
	trace.join(first);
	auto& commit = *trace.input.mutable_events(10)->mutable_storage_io();
	commit.set_attempt(2);
	trace.input.mutable_events(11)->mutable_storage_io()->set_attempt(2);
	commit.set_acknowledgement(v1::ANY);
	auto& gate = *commit.mutable_replay_gate();
	gate.set_complete(true);
	gate.set_no_cancellation(true);
	gate.set_equivalent(true);
	*gate.add_candidates() = first.id();
	*gate.add_candidates() = other.id();
	v1::Intervention change;
	*change.mutable_event() = trace.input.events(3).id();
	change.set_reduction_ns(70);
	CalibrationCheck check{true, .01, 60,
	                       CalibrationScope{"tenant", "job", "io12", 1, 1, scenario_key({change}), false, true}};
	auto replay = simulate(trace.input, {change}, check);
	ASSERT_TRUE(replay.has_signed_delta_ns()) << replay.DebugString() << solve(trace.input).DebugString();
	EXPECT_EQ(replay.signed_delta_ns(), 30);
	trace.input.mutable_events(2)->mutable_storage_io()->set_backoff_ns(4);
	EXPECT_FALSE(simulate(trace.input, {change}, check).has_signed_delta_ns());
}

TEST(StorageIO, ReplaysVerifiedQueuedReplicaBeforeSelectingTheWinner) {
	StorageTrace trace;
	auto& queue = trace.add(IO::DEVICE_QUEUE, 0, "other");
	auto& other = trace.replica("other", 100);
	auto& service = *trace.input.mutable_events(1);
	service.mutable_stamp()->set_raw_ns(10);
	service.mutable_stamp()->set_normalized_ns(10);
	*queue.mutable_storage_io()->mutable_end() = service.stamp();
	service.mutable_storage_io()->set_io_id("submitted");
	queue.mutable_storage_io()->set_io_id("submitted");
	*service.mutable_storage_io()->add_accepted() = queue.id();
	const auto& first = trace.replica("first", 60);
	trace.join(first);
	auto& commit = *trace.input.mutable_events(5)->mutable_storage_io();
	commit.set_acknowledgement(v1::ANY);
	auto& gate = *commit.mutable_replay_gate();
	gate.set_complete(true);
	gate.set_no_cancellation(true);
	gate.set_equivalent(true);
	*gate.add_candidates() = first.id();
	*gate.add_candidates() = other.id();
	v1::Intervention change;
	*change.mutable_event() = service.id();
	change.set_reduction_ns(70);
	CalibrationCheck check{true, .01, 60,
	                       CalibrationScope{"tenant", "job", "io7", 1, 1, scenario_key({change}), false, true}};
	auto replay = simulate(trace.input, {change}, check);
	ASSERT_TRUE(replay.has_signed_delta_ns()) << replay.DebugString();
	EXPECT_EQ(replay.signed_delta_ns(), 30);
	queue.mutable_storage_io()->set_io_id("different");
	EXPECT_FALSE(simulate(trace.input, {change}, check).has_signed_delta_ns());
}

TEST(StorageIO, ReplayReevaluatesOnlyCompleteNonCancellingReplicaRaces) {
	StorageTrace trace;
	const auto& other = trace.replica("other", 100);
	const auto& first = trace.replica("first", 60);
	trace.join(first);
	auto& commit = *trace.input.mutable_events(4)->mutable_storage_io();
	commit.set_acknowledgement(v1::ANY);
	v1::Intervention change;
	*change.mutable_event() = trace.input.events(0).id();
	change.set_reduction_ns(80);
	CalibrationCheck check{true, .01, 60,
	                       CalibrationScope{"tenant", "job", "io6", 1, 1, scenario_key({change}), false, true}};
	EXPECT_EQ(simulate(trace.input, {change}, check).status(), "unsupported_winner_change");
	auto& gate = *commit.mutable_replay_gate();
	gate.set_complete(true);
	gate.set_no_cancellation(true);
	gate.set_equivalent(true);
	*gate.add_candidates() = first.id();
	*gate.add_candidates() = other.id();
	auto sim = simulate(trace.input, {change}, check);
	ASSERT_TRUE(sim.has_signed_delta_ns()) << sim.DebugString();
	EXPECT_EQ(sim.signed_delta_ns(), 40);
	commit.set_acknowledgement(v1::QUORUM);
	commit.set_required(2);
	*commit.add_accepted() = other.id();
	check.observed_baseline_ns = 100;
	EXPECT_EQ(simulate(trace.input, {change}, check).signed_delta_ns(), 40);
	gate.set_no_cancellation(false);
	EXPECT_FALSE(simulate(trace.input, {change}, check).has_signed_delta_ns());
}
TEST(StorageIO, CancellationUsesMeasuredWinningAcknowledgement) {
	StorageTrace trace;
	const auto& other = trace.replica("other", 100);
	const auto& first = trace.replica("first", 60);
	trace.join(first);
	auto& commit = *trace.input.mutable_events(4)->mutable_storage_io();
	commit.set_acknowledgement(v1::ANY);
	auto& gate = *commit.mutable_replay_gate();
	gate.set_complete(true);
	gate.set_equivalent(true);
	gate.set_cancellation_barrier_ns(59);
	for (auto* ack : {&first, &other}) {
		*gate.add_candidates() = ack->id();
		auto& cost = *gate.add_winner_costs();
		*cost.mutable_winner() = ack->id();
		cost.set_cancellation_ns(ack == &first ? 59 : 10);
	}
	v1::Intervention change;
	*change.mutable_event() = trace.input.events(0).id();
	change.set_reduction_ns(80);
	CalibrationCheck check{true, .01, 120,
	                       CalibrationScope{"tenant", "job", "io6", 1, 1, scenario_key({change}), false, true}};
	auto result = simulate(trace.input, {change}, check);
	ASSERT_TRUE(result.has_signed_delta_ns()) << result.DebugString();
	EXPECT_EQ(result.signed_delta_ns(), 89);
	gate.mutable_winner_costs(0)->set_cancellation_ns(58);
	EXPECT_FALSE(simulate(trace.input, {change}, check).has_signed_delta_ns());
}

TEST(StorageIO, ReplicaRaceAdmitsOnlyValidatedPoolReleaseAndService) {
	StorageTrace trace;
	const auto& other = trace.replica("other", 100);
	const auto& first = trace.replica("first", 60);
	trace.join(first);
	auto& commit = *trace.input.mutable_events(4)->mutable_storage_io();
	commit.set_acknowledgement(v1::ANY);
	auto& gate = *commit.mutable_replay_gate();
	gate.set_complete(true);
	gate.set_equivalent(true);
	gate.set_no_cancellation(true);
	*gate.add_candidates() = first.id();
	*gate.add_candidates() = other.id();
	for (int index : {0, 2}) {
		auto& event = *trace.input.mutable_events(index);
		auto& pool = *event.mutable_replay_resource();
		*pool.mutable_pool() = *event.add_resources() =
		        StorageTrace::identity("replay_pool", "io", event.host_id());
		pool.set_discipline(v1::ReplayResource::FIFO_PRIORITY);
		pool.set_capacity(1);
		pool.set_members_complete(true);
		pool.set_initially_empty(true);
		pool.set_no_external_occupancy(true);
		pool.set_service_excludes_queueing(true);
		pool.set_non_preemptive(true);
		event.set_replay_release_ns(0);
	}
	auto& late = *trace.input.mutable_events(0);
	late.mutable_stamp()->set_normalized_ns(10);
	late.mutable_stamp()->set_raw_ns(10);
	late.set_replay_release_ns(10);
	v1::Intervention change;
	*change.mutable_event() = late.id();
	change.set_reduction_ns(80);
	CalibrationCheck check{true, .01, 60,
	                       CalibrationScope{"tenant", "job", "io6", 1, 1, scenario_key({change}), false, true}};
	const auto prediction = simulate(trace.input, {change}, check);
	ASSERT_TRUE(prediction.has_signed_delta_ns()) << prediction.DebugString();
	EXPECT_EQ(prediction.signed_delta_ns(), 40);
	late.set_replay_release_ns(9);
	EXPECT_EQ(simulate(trace.input, {change}, check).status(), "queue_baseline_mismatch");
	late.mutable_replay_resource()->set_initially_empty(false);
	EXPECT_FALSE(simulate(trace.input, {change}, check).has_signed_delta_ns());
}

TEST(StorageIO, UsesIndependentControlsAndDoesNotChargeParallelSlack) {
	StorageTrace t;
	auto& winner = t.replica("A", 100);
	auto& parallel = t.replica("B", 80);
	t.join(winner);
	auto& commit = *t.input.mutable_events(4)->mutable_storage_io();
	commit.set_required(2);
	*commit.add_accepted() = parallel.id();
	auto& seed = *t.input.mutable_events(0);
	*t.input.mutable_events(5)->mutable_storage_io()->mutable_join_begin() = seed.stamp();
	seed.mutable_stamp()->set_normalized_ns(10);
	seed.mutable_stamp()->set_raw_ns(10);
	auto& c = *seed.mutable_storage_io()->mutable_controls();
	c.set_context_digest(std::string(64, 'a'));
	c.set_independent(true);
	auto add = [&](const char* name, int finish, v1::EventId* ref) -> v1::Event& {
		auto& e = t.add(IO::DEVICE_SERVICE, finish, name);
		e.mutable_storage_io()->set_request_id(e.id().source_instance());
		e.mutable_storage_io()->mutable_controls()->set_context_digest(c.context_digest());
		*ref = e.id();
		return e;
	};
	add("A", 8, c.mutable_before());
	add("C", 30, c.mutable_peer());
	auto& local = add("D", 42, c.mutable_local());
	local.set_host_id(seed.host_id());
	for (auto& r : *local.mutable_resources())
		r.set_scope(seed.host_id());
	local.mutable_storage_io()->mutable_device()->set_scope(seed.host_id());
	local.mutable_storage_io()->mutable_target()->set_scope(seed.host_id());
	add("E", 20, c.mutable_healthy_device());
	for (auto& e : *t.input.mutable_events())
		e.mutable_storage_io()->set_operation("WRITE");
	v1::ImpactFilter filter;
	*filter.mutable_resource() = seed.storage_io().device();
	filter.set_input_cutoff_ns(1100);
	auto report = solve_impact(t.input, filter, {});
	ASSERT_EQ(report.impact_summary().targets_size(), 1) << report.DebugString();
	auto& target = report.impact_summary().targets(0);
	EXPECT_EQ(target.strongest_claim(), "L2") << target.DebugString();
	EXPECT_EQ(target.control_refs_size(), 4);
	EXPECT_EQ(target.delay_ns().lower_ns(), 20u);
	EXPECT_EQ(target.delay_ns().upper_ns(), 20u);
	EXPECT_FALSE(target.has_benefit_ns());
	commit.set_acknowledgement(v1::QUORUM);
	auto& gate = *commit.mutable_replay_gate();
	gate.set_complete(true);
	gate.set_equivalent(true);
	gate.set_no_cancellation(true);
	*gate.add_candidates() = winner.id();
	EXPECT_FALSE(solve_impact(t.input, filter, {}).impact_summary().targets(0).has_delay_ns());
	*gate.add_candidates() = parallel.id();
	EXPECT_TRUE(solve_impact(t.input, filter, {}).impact_summary().targets(0).has_delay_ns());
	commit.clear_replay_gate();
	commit.set_acknowledgement(v1::ALL);
	auto* consume = t.input.mutable_events(5)->mutable_storage_io();
	*consume->mutable_join_begin() = t.input.events(4).stamp();
	EXPECT_FALSE(solve_impact(t.input, filter, {}).impact_summary().targets(0).has_delay_ns());
	consume->clear_join_begin();
	EXPECT_FALSE(solve_impact(t.input, filter, {}).impact_summary().targets(0).has_delay_ns());
	*consume->mutable_join_begin() = seed.stamp();
	c.set_independent(false);
	auto confounded = solve_impact(t.input, filter, {});
	EXPECT_EQ(confounded.impact_summary().targets(0).strongest_claim(), "L1");
	EXPECT_EQ(confounded.impact_summary().targets(0).missing_evidence(0), "shared_confounder");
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

class CheckpointGpu : public testing::Test, public StorageTrace {
protected:
	static void at(v1::ClockStamp& stamp, uint64_t ns) {
		stamp.set_domain("unix");
		stamp.set_calibration_epoch(1);
		stamp.set_raw_ns(ns);
		stamp.set_normalized_ns(ns);
		stamp.set_uncertainty_ns(0);
	}

	void SetUp() override {
		join(replica("a", 90));
		for (auto& event : *input.mutable_events()) {
			event.set_capture_ref("capture");
			at(*event.mutable_stamp(), event.stamp().raw_ns());
			if (event.storage_io().has_end())
				at(*event.mutable_storage_io()->mutable_end(), event.storage_io().end().raw_ns());
		}
		auto& consume = *input.mutable_events(3);
		at(*consume.mutable_storage_io()->mutable_join_begin(), 100);
		auto& wait = *input.add_events();
		wait = consume;
		wait.clear_resources();
		wait.set_provider("etrace-workload");
		wait.mutable_id()->set_source_instance("wait");
		at(*wait.mutable_stamp(), 100);
		auto& w = *wait.mutable_workload_phase();
		w.set_workload_kind("training");
		w.set_phase("CHECKPOINT_WAIT");
		w.set_measurement_scope("training");
		w.set_engine_version("storage-v1");
		w.set_engine_epoch(1);
		w.set_global_step(7);
		w.set_rank(0);
		w.set_run_key("job");
		w.set_unit_key(sha256_hex(R"(["checkpoint","shard",1])"));
		w.set_attempt(1);
		w.set_result(v1::SATISFIED);
		*w.mutable_boundary_ref() = consume.id();
		*w.mutable_end() = consume.stamp();
		const std::string uuid(32, 'd');
		const std::string context = std::string(32, 'a') + ":22";
		const std::string stream = context + ":4";
		*wait.add_resources() = identity("cuda_external", "123", "trainer");
		*wait.add_resources() = identity("checkpoint_gpu", uuid, "trainer");
		*wait.add_resources() = identity("checkpoint_process", "boot:6:77", "trainer");
		*wait.add_resources() = identity("checkpoint_stream", stream, "trainer");
		auto& kernel = *input.add_events();
		kernel = consume;
		kernel.clear_capture_ref();
		kernel.clear_resources();
		kernel.set_provider("etrace-cupti");
		kernel.mutable_id()->set_source_instance("device");
		at(*kernel.mutable_stamp(), 160);
		auto& activity = *kernel.mutable_activity();
		activity.set_activity_kind("cuda_kernel");
		activity.set_stream_sequence(1);
		activity.set_predecessors_complete(true);
		at(*activity.mutable_end(), 180);
		auto& scope = *kernel.mutable_execution_scope();
		scope.set_host_boot_id("boot");
		scope.set_host_tgid(20);
		scope.set_namespace_tgid(6);
		scope.set_pid_namespace(77);
		*scope.mutable_process() = identity("process", "boot:20", "trainer");
		*scope.mutable_device() = identity("gpu", uuid, "trainer");
		*scope.mutable_physical_device() = scope.device();
		*scope.mutable_context() = identity("cuda_context", context, "trainer");
		*scope.mutable_stream() = identity("cuda_stream", stream, "trainer");
		*kernel.mutable_actor() = scope.stream();
		for (const auto* id : {&scope.device(), &scope.context(), &scope.stream(), &wait.resources(0)})
			*kernel.add_resources() = *id;
		*input.mutable_target() = kernel.id();
		for (const auto& event : input.events())
			ASSERT_TRUE(valid(event)) << event.DebugString();
	}

	static bool linked(const v1::Diagnosis& d) {
		return std::ranges::any_of(d.edges(), [](const auto& edge) {
			return edge.grade() == v1::SEMANTIC && edge.relation() == v1::EXECUTION_ORDER &&
			       edge.prerequisite().source_instance() == "wait" &&
			       edge.dependent().source_instance() == "device";
		});
	}
};

TEST_F(CheckpointGpu, DiscoversTheJoinedFutureOfOneTaggedLaunch) {
	const auto report = solve(input);
	ASSERT_TRUE(linked(report)) << report.DebugString();
	EXPECT_EQ(report.status(), "COMPLETE") << report.DebugString();
	EXPECT_EQ(report.edges_size(), 5);
	EXPECT_FALSE(report.has_peer_gpu_impact_ns());
}

TEST_F(CheckpointGpu, RejectsAmbiguousAndRecycledLaunches) {
	for (int i = 0; i < 16; ++i) {
		auto copy = input;
		auto& wait = *copy.mutable_events(4);
		auto& kernel = *copy.mutable_events(5);
		switch (i) {
			case 0:
				wait.mutable_resources(2)->set_generation(2);
				break;
			case 1:
				wait.mutable_resources(3)->set_generation(2);
				break;
			case 2:
				wait.mutable_resources(1)->set_opaque_id(std::string(32, 'f'));
				break;
			case 3:
				*wait.add_resources() = wait.resources(0);
				break;
			case 4:
				*copy.add_events() = kernel;
				copy.mutable_events(6)->mutable_id()->set_sequence(2);
				break;
			case 5:
				kernel.mutable_stamp()->set_uncertainty_ns(40);
				break;
			case 6:
				copy.mutable_events(3)->mutable_storage_io()->set_joined(false);
				break;
			case 7:
				wait.mutable_workload_phase()->set_unit_key("different");
				break;
			case 8:
				wait.clear_resources();
				break;
			case 9:
				kernel.mutable_activity()->set_launch_instance(5);
				break;
			case 10:
				wait.set_capture_ref("unrelated");
				break;
			case 11:
				wait.mutable_resources(0)->set_opaque_id("0");
				kernel.mutable_resources(3)->set_opaque_id("0");
				break;
			case 12:
				wait.mutable_workload_phase()->mutable_end()->set_normalized_ns(106);
				break;
			case 13:
				copy.mutable_events(3)->mutable_stamp()->set_uncertainty_ns(80);
				break;
			case 14:
				copy.mutable_events(2)->set_capture_ref("other-capture");
				break;
			case 15:
				kernel.mutable_execution_scope()->mutable_context()->set_generation(2);
				kernel.mutable_resources(1)->set_generation(2);
				break;
		}
		EXPECT_FALSE(linked(solve(copy))) << i;
	}
}

}  // namespace
}  // namespace etrace::causality
