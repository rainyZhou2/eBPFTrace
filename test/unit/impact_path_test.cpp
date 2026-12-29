#include <gtest/gtest.h>

#include <algorithm>
#include <string>

#include "causality/impact.h"
#include "causality/solved.h"
#include "core/causality/facts.h"

namespace etrace::causality {
namespace {

class ImpactPath : public testing::Test {
protected:
	v1::WindowInput input;
	v1::ImpactFilter filter;

	void SetUp() override {
		input.set_tenant("tenant");
		input.set_job_id("job");
		input.set_begin_ns(1);
		input.set_end_ns(1000);
		input.set_revision(3);
		filter.set_input_cutoff_ns(1001);
	}

	static v1::ClockStamp stamp(int64_t at) {
		v1::ClockStamp time;
		time.set_domain("monotonic");
		time.set_calibration_epoch(1);
		time.set_raw_ns(at);
		time.set_normalized_ns(at);
		time.set_uncertainty_ns(0);
		return time;
	}

	static v1::Identity resource(std::string kind, const std::string& name, const std::string& scope) {
		v1::Identity id;
		id.set_kind(std::move(kind));
		id.set_opaque_id(name);
		id.set_scope(scope);
		id.set_generation(1);
		return id;
	}

	v1::Event& service(const std::string& name, int begin, int finish, const std::string& host = "a") {
		auto& e = *input.add_events();
		e.mutable_id()->set_source_instance(name);
		e.mutable_id()->set_sequence(1);
		e.set_host_id(host);
		e.set_provider("scheduler");
		e.set_schema_version(1);
		e.set_job_id(input.job_id());
		*e.mutable_stamp() = stamp(begin);
		*e.mutable_execution()->mutable_end() = stamp(finish);
		e.mutable_execution()->set_kind(v1::RESOURCE_SERVICE);
		e.mutable_execution()->set_predecessors_complete(true);
		*e.add_resources() = resource("execution_fence", name, host);
		return e;
	}

	static void link(const v1::Event& parent, v1::Event& child) {
		auto& dependency = *child.add_dependencies();
		dependency.set_relation(v1::EXECUTION_ORDER);
		*dependency.mutable_prerequisite() = parent.id();
		*dependency.mutable_resource() = parent.resources(0);
		*child.add_resources() = parent.resources(0);
	}

	v1::Event& measured(const std::string& kind, bool explicit_refs = false) {
		auto& seed = service("seed", 100, 180);
		*filter.mutable_resource() = resource(kind, "0", "a");
		*seed.add_resources() = filter.resource();
		auto& c = *seed.mutable_delay_controls();
		c.set_context_digest(std::string(64, 'a'));
		c.set_independent(true);
		unsigned index = 0;
		for (auto* ref :
		     {c.mutable_before(), c.mutable_local(), c.mutable_peer(), c.mutable_healthy_device()}) {
			auto& e = service("control" + std::to_string(index), index ? 105 : 10, index ? 135 : 30,
			                  index < 2 ? "a" : "remote" + std::to_string(index));
			*e.add_resources() = resource(kind, std::to_string(index), e.host_id());
			e.mutable_delay_controls()->set_context_digest(c.context_digest());
			e.mutable_delay_controls()->set_independent(true);
			*ref = e.id();
			++index;
		}
		if (!explicit_refs) {
			c.clear_before();
			c.clear_local();
			c.clear_peer();
			c.clear_healthy_device();
		}
		return seed;
	}

	v1::ImpactTarget target() const {
		const auto report = solve_impact(input, filter, {});
		EXPECT_EQ(report.impact_summary().targets_size(), 1) << report.DebugString();
		return report.impact_summary().targets_size() ? report.impact_summary().targets(0) : v1::ImpactTarget{};
	}
};

TEST_F(ImpactPath, IndependentSnapshotControlsBoundServiceDelayAcrossKinds) {
	for (const char* kind : {"network_queue", "cpu", "gpu_partition", "block_device"}) {
		input.clear_events();
		auto& seed = measured(kind);
		auto& done = service("target", 180, 180);
		done.mutable_execution()->set_kind(v1::TARGET_BOUNDARY);
		link(seed, done);
		auto t = target();
		ASSERT_EQ(t.strongest_claim(), "L2") << t.DebugString();
		EXPECT_EQ(t.delay_ns().lower_ns(), 50);
		EXPECT_EQ(t.delay_ns().upper_ns(), 60);
		EXPECT_EQ(t.control_refs_size(), 4);
		input.mutable_events(2)->mutable_delay_controls()->set_independent(false);
		EXPECT_FALSE(target().has_delay_ns());
		input.mutable_events(2)->mutable_delay_controls()->set_independent(true);
		input.mutable_events(3)->set_workload_class("different");
		EXPECT_FALSE(target().has_delay_ns());
	}
}

TEST_F(ImpactPath, IndependentControlCannotBeACompetingParentOrDifferentWorkload) {
	auto& seed = measured("nic", true);
	auto& target_event = service("target", 180, 180);
	target_event.mutable_execution()->set_kind(v1::TARGET_BOUNDARY);
	link(seed, target_event);
	auto* local = input.mutable_events(2);
	local->set_workload_class("other");
	auto t = target();
	EXPECT_EQ(t.strongest_claim(), "L1");
	ASSERT_EQ(t.contradicting_refs_size(), 1);
	EXPECT_EQ(key(t.contradicting_refs(0)), key(local->id()));
	local->clear_workload_class();
	link(*local, target_event);
	t = target();
	EXPECT_FALSE(t.has_delay_ns());
	EXPECT_EQ(t.paths(0).competing_refs_size(), 1);
}

TEST_F(ImpactPath, MissingOrClippedControlScanNeverClaimsDelay) {
	auto& seed = measured("cpu");
	auto& done = service("target", 180, 180);
	done.mutable_execution()->set_kind(v1::TARGET_BOUNDARY);
	link(seed, done);
	const auto clipped = solve_impact(input, filter, {.max_edges = 4});
	EXPECT_TRUE(clipped.truncated());
	EXPECT_EQ(clipped.status(), "PARTIAL");
	for (const auto& t : clipped.impact_summary().targets())
		EXPECT_FALSE(t.has_delay_ns());
	auto& extra = service("slow-control", 112, 202, "peer-3");
	*extra.add_resources() = resource("cpu", "7", extra.host_id());
	*extra.mutable_delay_controls() = seed.delay_controls();
	const auto t = target();
	EXPECT_FALSE(t.has_delay_ns());
	ASSERT_EQ(t.contradicting_refs_size(), 1);
	EXPECT_EQ(t.contradicting_refs(0).source_instance(), "slow-control");
}

TEST_F(ImpactPath, AggregateBindsEveryReadyMemberAndCapsAgainstTheSecondLatest) {
	auto& seed = measured("gpu");
	auto& earlier = service("rank", 100, 162);
	auto& done = service("target", 180, 180);
	done.mutable_execution()->set_kind(v1::TARGET_BOUNDARY);
	auto solve_gate = [&](int gate_time, bool complete, bool duplicate, unsigned quorum = 0) {
		detail::Solved result;
		Window window(input, {}, result.diagnosis);
		result.events = {&seed, &earlier, &done};
		result.graph = {{80, {}}, {62, {}}, {0, {3}}, {0, {0, 1}}};
		auto* gate = result.diagnosis.add_aggregate_nodes();
		gate->set_aggregate_id("group");
		gate->set_predicate(quorum ? v1::QUORUM : v1::ALL);
		if (quorum)
			gate->set_quorum(quorum);
		gate->set_complete(complete);
		gate->set_maximum_ready_ns(gate_time);
		gate->set_upper_ready_ns(gate_time);
		for (unsigned i = 0; i < 2; ++i) {
			auto* member = gate->add_members();
			member->set_rank(i);
			const auto* parent = result.events[duplicate ? 0 : i];
			*member->mutable_evidence() = parent->id();
			member->set_earliest_ns(end(*parent)->normalized_ns());
			member->set_latest_ns(end(*parent)->normalized_ns());
		}
		std::set<std::string> reasons;
		detail::finish_impact(result, window, filter, reasons, {});
		return result.diagnosis.impact_summary().targets(0);
	};
	const auto verified = solve_gate(180, true, false);
	ASSERT_EQ(verified.strongest_claim(), "L2") << verified.DebugString();
	EXPECT_EQ(verified.delay_ns().upper_ns(), 18u);
	EXPECT_EQ(verified.witness_refs(1).aggregate_id(), "group");
	EXPECT_EQ(verified.paths(0).competing_refs(0).source_instance(), "rank");
	EXPECT_FALSE(solve_gate(181, true, false).has_delay_ns());
	EXPECT_FALSE(solve_gate(180, false, false).has_delay_ns());
	EXPECT_FALSE(solve_gate(180, true, true).has_delay_ns());
	EXPECT_FALSE(solve_gate(162, true, false, 1).has_delay_ns());
	*earlier.mutable_execution()->mutable_end() = stamp(192);
	auto first = solve_gate(180, true, false, 1);
	EXPECT_EQ(first.strongest_claim(), "L2") << first.DebugString();
	*earlier.mutable_execution()->mutable_end() = stamp(180);
	EXPECT_FALSE(solve_gate(180, true, false, 1).has_delay_ns());
}

TEST_F(ImpactPath, ClosedAnyAndQuorumKeepWitnessAndRejectFasterUnselectedWork) {
	auto& seed = measured("cpu", true);
	auto& alternate = service("alternate", 100, 205);
	auto& wait = service("wait", 100, 180);
	auto* w = wait.mutable_wait();
	w->set_wait_id("first-ready");
	w->set_mode(v1::ANY);
	w->set_outcome(v1::SATISFIED);
	w->set_completion_relation(v1::EXECUTION_ORDER);
	*w->mutable_end() = stamp(180);
	auto* gate = w->mutable_replay_gate();
	gate->set_complete(true);
	gate->set_equivalent(true);
	gate->set_no_cancellation(true);
	for (auto* e : {&seed, &alternate}) {
		*w->add_prerequisites() = e->resources(0);
		*gate->add_candidates() = e->id();
	}
	link(seed, wait);
	*wait.add_resources() = alternate.resources(0);
	auto t = target();
	ASSERT_EQ(t.strongest_claim(), "L2") << t.DebugString();
	ASSERT_EQ(t.paths(0).competing_refs_size(), 1);
	EXPECT_EQ(t.paths(0).competing_refs(0).source_instance(), "alternate");
	gate->set_no_cancellation(false);
	EXPECT_FALSE(target().has_delay_ns());
	gate->set_cancellation_barrier_ns(4);
	*w->mutable_end() = stamp(184);
	w->set_timeout_ns(90);
	EXPECT_TRUE(target().has_delay_ns());
	w->set_timeout_ns(84);
	EXPECT_FALSE(target().has_delay_ns());
	w->clear_timeout_ns();
	*w->mutable_end() = stamp(180);
	gate->clear_cancellation_barrier_ns();
	gate->set_no_cancellation(true);
	*alternate.mutable_execution()->mutable_end() = stamp(165);
	t = target();
	EXPECT_FALSE(t.has_delay_ns());
	ASSERT_EQ(t.contradicting_refs_size(), 1);
	EXPECT_EQ(t.contradicting_refs(0).source_instance(), "alternate");
	w->set_mode(v1::QUORUM);
	w->set_quorum(2);
	link(alternate, wait);
	t = target();
	EXPECT_EQ(t.strongest_claim(), "L2") << t.DebugString();
	EXPECT_EQ(t.delay_ns().upper_ns(), 15);
}

TEST_F(ImpactPath, ConcurrentPoolNeedsSpareCapacityAndProvenIndependentOccupants) {
	auto& seed = measured("cpu", true);
	auto& done = service("target", 180, 180);
	done.mutable_execution()->set_kind(v1::TARGET_BOUNDARY);
	link(seed, done);
	auto& other = service("other", 120, 140);
	*other.add_resources() = filter.resource();
	other.mutable_delay_controls()->set_context_digest(std::string(64, 'b'));
	other.mutable_delay_controls()->set_independent(true);
	for (auto* e : {&seed, &other}) {
		*e->mutable_actor() = resource("thread", e->id().source_instance(), "a");
		e->set_replay_release_ns(0);
		auto& pool = *e->mutable_replay_resource();
		*pool.mutable_pool() = *e->add_resources() = resource("replay_pool", "cpu", "a");
		pool.set_capacity(3);
		pool.set_discipline(v1::ReplayResource::FIFO_PRIORITY);
		pool.set_members_complete(true);
		pool.set_initially_empty(true);
		pool.set_no_external_occupancy(true);
		pool.set_non_preemptive(true);
		pool.set_service_excludes_queueing(true);
	}
	auto observed = target();
	EXPECT_EQ(observed.strongest_claim(), "L2") << observed.DebugString();
	other.mutable_replay_resource()->set_members_complete(false);
	EXPECT_FALSE(target().has_delay_ns());
	other.mutable_replay_resource()->set_members_complete(true);
	other.mutable_replay_resource()->set_capacity(1);
	seed.mutable_replay_resource()->set_capacity(1);
	EXPECT_FALSE(target().has_delay_ns());
	*other.mutable_stamp() = stamp(180);
	*other.mutable_execution()->mutable_end() = stamp(200);
	other.set_replay_release_ns(15);
	auto queued = target();
	EXPECT_EQ(queued.strongest_claim(), "L2") << queued.DebugString();
	*other.mutable_stamp() = stamp(182);
	EXPECT_FALSE(target().has_delay_ns());
}

TEST_F(ImpactPath, UnmodeledConcurrentServicePreventsAttributionAndNamesCounterevidence) {
	auto& seed = measured("gpu", true);
	auto& done = service("target", 180, 180);
	done.mutable_execution()->set_kind(v1::TARGET_BOUNDARY);
	link(seed, done);
	auto& competitor = service("background", 125, 140);
	*competitor.add_resources() = filter.resource();
	auto t = target();
	EXPECT_EQ(t.strongest_claim(), "L1");
	ASSERT_EQ(t.contradicting_refs_size(), 1);
	EXPECT_EQ(t.contradicting_refs(0).source_instance(), "background");
	competitor.mutable_resources(1)->set_generation(2);
	EXPECT_EQ(target().strongest_claim(), "L2");
}

TEST_F(ImpactPath, FailedStorageAttemptOnlyReachesConsumerThroughVerifiedRetry) {
	using IO = v1::StorageIO;
	auto add = [&](IO::Phase phase, int at, int attempt, const char* disk) -> v1::Event& {
		auto& e = service("io" + std::to_string(input.events_size()), at, at);
		e.set_provider("etrace-storage");
		e.set_contract_revision(1);
		e.clear_resources();
		auto& io = *e.mutable_storage_io();
		io.set_phase(phase);
		io.set_request_id("request");
		io.set_operation("WRITE");
		io.set_attempt(attempt);
		io.set_checkpoint_id("checkpoint");
		io.set_commit_generation(1);
		io.set_future_id("future");
		io.set_shard_id("shard");
		io.set_cluster("cluster");
		io.set_placement_version("placement");
		io.set_snapshot_ref("snapshot");
		io.set_valid_until_ns(999);
		io.set_length(4096);
		io.set_outcome(v1::SATISFIED);
		if (disk) {
			io.set_fragment_id("part");
			io.set_actual_hit(true);
			*io.mutable_device() = resource("nvme", disk, "a");
			*io.mutable_target() = resource("storage_target", disk, "a");
			*e.add_resources() = io.device();
			*e.add_resources() = io.target();
			*e.add_resources() = resource("storage_request", "request", "job");
		}
		if (phase == IO::DEVICE_SERVICE)
			*io.mutable_end() = stamp(at + 20);
		if (phase == IO::REPLICA_ACK || phase == IO::COMMIT)
			*e.add_resources() = resource("checkpoint_shard", "shard", "job");
		if (phase == IO::COMMIT || phase == IO::CONSUME)
			*e.add_resources() = resource("checkpoint_future", "future", "job");
		return e;
	};
	auto& first = add(IO::DEVICE_SERVICE, 10, 1, "bad");
	first.mutable_storage_io()->set_outcome(v1::TIMED_OUT);
	*filter.mutable_resource() = first.storage_io().device();
	auto& second = add(IO::DEVICE_SERVICE, 40, 2, "good");
	*second.mutable_storage_io()->mutable_retry_after() = first.id();
	second.mutable_storage_io()->set_backoff_ns(10);
	auto& ack = add(IO::REPLICA_ACK, 61, 2, "good");
	*ack.mutable_storage_io()->add_accepted() = second.id();
	auto& commit = add(IO::COMMIT, 62, 2, nullptr);
	commit.mutable_storage_io()->set_required(1);
	commit.mutable_storage_io()->set_acknowledgement(v1::ALL);
	*commit.mutable_storage_io()->add_accepted() = ack.id();
	auto& consume = add(IO::CONSUME, 63, 2, nullptr);
	consume.mutable_storage_io()->set_joined(true);
	*consume.mutable_storage_io()->add_accepted() = commit.id();
	const auto t = target();
	EXPECT_EQ(t.strongest_claim(), "L1") << t.DebugString();
	EXPECT_FALSE(t.has_delay_ns());
	EXPECT_EQ(t.witness_refs_size(), 5);
	ASSERT_GT(t.missing_evidence_size(), 0);
	EXPECT_EQ(t.missing_evidence(0), "failed_attempt_trigger_only");
	second.mutable_storage_io()->set_backoff_ns(11);
	EXPECT_TRUE(solve_impact(input, filter, {}).impact_summary().targets().empty());

	second.mutable_storage_io()->set_backoff_ns(10);
	*consume.mutable_storage_io()->mutable_join_begin() = stamp(40);
	*filter.mutable_resource() = second.storage_io().device();
	auto& context = *second.mutable_storage_io()->mutable_controls();
	context.set_context_digest(std::string(64, 'e'));
	context.set_independent(true);
	for (int i = 0; i < 4; ++i) {
		const auto suffix = std::to_string(i);
		const auto host = i < 2 ? "a" : "peer" + suffix;
		const auto begin = i == 0 ? 25 : 44 + i;
		auto& failure = add(IO::DEVICE_SERVICE, begin - 20, 1, "unavailable");
		failure.mutable_storage_io()->set_outcome(v1::TIMED_OUT);
		*failure.mutable_storage_io()->mutable_end() = stamp(begin - 10);
		auto& control = add(IO::DEVICE_SERVICE, begin, 2, i == 0 ? "good" : "other");
		auto& io = *control.mutable_storage_io();
		io.set_backoff_ns(10);
		*io.mutable_retry_after() = failure.id();
		*io.mutable_end() = stamp(begin + 5);
		*io.mutable_controls() = context;
		for (auto* event : {&failure, &control}) {
			event->set_host_id(host);
			event->mutable_storage_io()->set_request_id("control" + suffix);
			event->mutable_storage_io()->mutable_target()->set_scope(host);
			event->mutable_storage_io()->mutable_device()->set_scope(host);
			event->mutable_resources(0)->set_scope(host);
			event->mutable_resources(1)->set_scope(host);
			event->mutable_resources(2)->set_opaque_id("control" + suffix);
		}
	}
	const auto retry = target();
	EXPECT_EQ(retry.strongest_claim(), "L2") << retry.DebugString();
	EXPECT_EQ(retry.delay_ns().lower_ns(), 15u);
	input.mutable_events(5)->mutable_storage_io()->set_outcome(v1::ERROR);
	EXPECT_FALSE(target().has_delay_ns());
}
}  // namespace
}  // namespace etrace::causality
