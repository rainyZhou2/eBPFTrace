#include <gtest/gtest.h>

#include <algorithm>
#include <set>
#include <stop_token>

#include "causality/engine.h"
#include "causality/impact.h"
#include "causality/incremental.h"
#include "causality/manifest.h"
#include "causality/partition/execution.h"
#include "causality/partition/window_graph.h"
#include "causality/solver_policy.h"
#include "core/causality/facts.h"
#include "platform/digest.h"

namespace etrace::causality {
namespace {

class LocalSolver : public testing::Test {
protected:
	v1::WindowInput input;

	void SetUp() override {
		input.set_tenant("tenant");
		input.set_job_id("job");
		input.set_revision(4);
		input.set_begin_ns(10);
		input.set_end_ns(1000);
	}

	static void stamp(v1::ClockStamp* at, uint64_t ns) {
		at->set_domain("monotonic");
		at->set_calibration_epoch(1);
		at->set_raw_ns(ns);
		at->set_normalized_ns(ns);
		at->set_uncertainty_ns(0);
	}

	static v1::Identity identity(std::string kind, std::string id) {
		v1::Identity resource;
		resource.set_kind(std::move(kind));
		resource.set_scope("host");
		resource.set_opaque_id(std::move(id));
		resource.set_generation(1);
		return resource;
	}

	v1::Event& slice(std::string source, uint64_t begin, uint64_t finish) {
		auto& event = *input.add_events();
		event.mutable_id()->set_source_instance(std::move(source));
		event.mutable_id()->set_sequence(1);
		event.set_schema_version(1);
		event.set_job_id(input.job_id());
		event.set_host_id("host");
		event.set_provider("linux");
		stamp(event.mutable_stamp(), begin);
		stamp(event.mutable_execution()->mutable_end(), finish);
		event.mutable_execution()->set_kind(v1::RESOURCE_SERVICE);
		event.mutable_execution()->set_predecessors_complete(true);
		*event.add_resources() = identity("execution_fence", "join");
		*input.mutable_target() = event.id();
		return event;
	}

	static void after(v1::Event& dependent, const v1::Event& prerequisite) {
		auto& dep = *dependent.add_dependencies();
		*dep.mutable_prerequisite() = prerequisite.id();
		*dep.mutable_resource() = prerequisite.resources(0);
		dep.set_relation(v1::EXECUTION_ORDER);
	}

	static bool reason(const v1::Diagnosis& out, std::string_view name) {
		return std::ranges::find(out.unknown_reasons(), name) != out.unknown_reasons().end();
	}
};

TEST_F(LocalSolver, BioOverlapIsEvidenceButNotSerialWork) {
	auto& request = slice("block_io", 30, 50);
	*request.mutable_resources(0) = identity("block_request", "q:30");
	*request.add_resources() = identity("bio", "op");
	auto& service = slice("bio_wait", 20, 60);
	*service.mutable_resources(0) = identity("bio", "op");
	auto completed = identity("bio_completed", "op");
	completed.set_generation(50);
	*service.add_resources() = completed;
	const auto out = solve(input);
	ASSERT_EQ(out.edges_size(), 1);
	EXPECT_EQ(out.edges(0).relation(), v1::OBSERVED_ASSOCIATION);
	EXPECT_EQ(out.edges(0).grade(), v1::OBSERVED);
	EXPECT_EQ(out.edges(0).reason(), "verified_bio_overlap");
	EXPECT_EQ(out.edges(0).evidence_refs_size(), 2);
	EXPECT_EQ(out.critical_path().duration().lower_ns(), 40u);
	EXPECT_FALSE(out.edges(0).has_separation());
	input.set_end_ns(55);
	EXPECT_TRUE(reason(solve(input), "unverified_window_membership"));
	EXPECT_NE(solve(input).edges(0).grade(), v1::OBSERVED);
	input.set_end_ns(1000);
	request.mutable_resources(1)->set_generation(2);
	EXPECT_TRUE(reason(solve(input), "missing_io_wait"));
	request.mutable_resources(1)->set_generation(1);
	request.set_host_id("other");
	EXPECT_EQ(solve(input).edges_size(), 0);
	request.set_host_id("host");
	service.mutable_resources(1)->set_generation(49);
	EXPECT_NE(solve(input).edges(0).grade(), v1::OBSERVED);
	service.mutable_resources(1)->set_generation(50);
	*input.add_events() = request;
	EXPECT_EQ(solve(input).edges(0).grade(), v1::OBSERVED);
	input.mutable_events(2)->mutable_id()->set_sequence(2);
	auto clipped = solve(input, {.max_events = 2});
	ASSERT_TRUE(clipped.truncated());
	ASSERT_EQ(clipped.edges_size(), 1);
	EXPECT_NE(clipped.edges(0).grade(), v1::OBSERVED);
	auto& dep = *service.add_dependencies();
	dep.set_relation(v1::OBSERVED_ASSOCIATION);
	*dep.mutable_resource() = request.resources(1);
	*dep.mutable_prerequisite() = request.id();
	const auto ambiguous = solve(input);
	EXPECT_TRUE(reason(ambiguous, "ambiguous_bio_binding"));
	EXPECT_TRUE(
	        std::ranges::none_of(ambiguous.edges(), [](const auto& edge) { return edge.grade() == v1::OBSERVED; }));
}

TEST_F(LocalSolver, SocketOverlapUsesLocalCookieAndHalfOpenWait) {
	auto& tx = slice("retransmit", 25, 25);
	*tx.mutable_resources(0) = identity("socket_cookie", "365");
	*tx.add_resources() = identity("tcp_retransmit", "365");
	auto& wait = slice("socket", 20, 60);
	*wait.mutable_resources(0) = tx.resources(0);
	*wait.add_resources() = identity("tcp_wait_data", "wait");
	wait.mutable_wait()->set_mode(v1::OPAQUE);
	stamp(wait.mutable_wait()->mutable_end(), 60);
	auto out = solve(input);
	ASSERT_EQ(out.edges_size(), 1);
	EXPECT_EQ(out.edges(0).reason(), "socket_retransmit_overlap");
	EXPECT_EQ(out.edges(0).grade(), v1::OBSERVED);
	EXPECT_EQ(out.edges(0).evidence_refs_size(), 2);
	EXPECT_TRUE(out.root_candidates().empty());
	tx.set_host_id("other");
	EXPECT_TRUE(solve(input).edges().empty());
	tx.set_host_id("host");
	tx.mutable_resources(0)->set_generation(2);
	EXPECT_TRUE(solve(input).edges().empty());
	tx.mutable_resources(0)->set_generation(1);
	stamp(tx.mutable_stamp(), 60);
	stamp(tx.mutable_execution()->mutable_end(), 60);
	EXPECT_TRUE(solve(input).edges().empty());
	wait.mutable_resources()->DeleteSubrange(0, 1);
	EXPECT_TRUE(reason(solve(input), "missing_socket_wait"));
}

TEST_F(LocalSolver, MemoryOverlapKeepsParentDurationAndRejectsReusedTid) {
	auto& reclaim = slice("reclaim", 20, 40);
	*reclaim.mutable_resources(0) = identity("direct_reclaim", "reclaim");
	*reclaim.mutable_actor() = identity("thread", "20:21");
	auto& compact = slice("compact", 30, 35);
	*compact.mutable_resources(0) = identity("compaction", "compact");
	*compact.mutable_actor() = reclaim.actor();
	auto& fault = slice("fault", 10, 60);
	*fault.mutable_resources(0) = identity("page_fault", "fault");
	*fault.mutable_actor() = reclaim.actor();
	const auto out = solve(input);
	ASSERT_EQ(out.edges_size(), 2);
	for (const auto& edge : out.edges()) {
		EXPECT_EQ(edge.reason(), "nested_memory_service");
		EXPECT_EQ(edge.grade(), v1::OBSERVED);
	}
	EXPECT_EQ(out.critical_path().duration().lower_ns(), 50u);
	EXPECT_EQ(out.critical_path().critical_nodes_size(), 1);
	compact.mutable_actor()->set_generation(2);
	EXPECT_EQ(solve(input).edges_size(), 1);
	stamp(reclaim.mutable_execution()->mutable_end(), 65);
	EXPECT_TRUE(solve(input).edges().empty());
}

TEST_F(LocalSolver, RunnableOverlapCannotDisplaceThreadOrder) {
	auto& prior = slice("scheduler", 10, 20);
	prior.mutable_execution()->set_kind(v1::CPU_EXECUTION);
	*prior.mutable_actor() = identity("thread", "t");
	auto& run = slice("runnable", 20, 400);
	run.mutable_execution()->set_kind(v1::CPU_RUNNABLE);
	*run.mutable_actor() = prior.actor();
	*run.mutable_resources(0) = identity("cpu", "1");
	for (int i = 0; i < 130; ++i) {
		auto& irq = slice("irq" + std::to_string(i), 21 + 2 * i, 22 + 2 * i);
		*irq.mutable_resources(0) = run.resources(0);
		*irq.add_resources() = identity("irq", "1:2");
	}
	*input.mutable_target() = run.id();
	for (size_t n : {1, 500}) {
		const auto result = solve(input, {.max_edges = n});
		ASSERT_GE(result.edges_size(), 1);
		EXPECT_EQ(result.edges(0).relation(), v1::THREAD_ORDER);
		EXPECT_EQ(result.edges(0).grade(), v1::SEMANTIC);
	}
}

TEST_F(LocalSolver, RunnableOverlapRequiresCpuAndMigrationRequiresActor) {
	auto& interrupt = slice("irq", 15, 25);
	*interrupt.mutable_resources(0) = identity("cpu", "4");
	interrupt.mutable_resources(0)->set_partial(true);
	interrupt.mutable_resources(0)->set_generation(0);
	*interrupt.add_resources() = identity("irq", "4:23");
	auto& move = slice("sched_detail", 40, 40);
	*move.mutable_actor() = identity("thread", "20:21");
	auto* transition = move.mutable_transition();
	transition->set_previous(v1::RUNNABLE);
	transition->set_next(v1::RUNNABLE);
	transition->set_reason("sched_migrate_task");
	transition->set_cpu(2);
	auto& queue = slice("sched", 20, 60);
	*queue.mutable_actor() = move.actor();
	*queue.mutable_resources(0) = interrupt.resources(0);
	queue.mutable_execution()->set_kind(v1::CPU_RUNNABLE);
	auto out = solve(input);
	ASSERT_EQ(out.edges_size(), 2);
	EXPECT_TRUE(reason(out, "runnable_irq_overlap"));
	EXPECT_TRUE(reason(out, "runnable_migration"));
	EXPECT_EQ(out.critical_path().duration().lower_ns(), 40u);
	EXPECT_FALSE(out.has_thread_blocked_ns());
	queue.mutable_resources(0)->set_opaque_id("5");
	move.mutable_actor()->set_generation(2);
	EXPECT_TRUE(solve(input).edges().empty());
}

TEST_F(LocalSolver, OversizedWindowPreservesTargetClosureIndependentlyOfInputOrder) {
	for (int n = 0; n < 100; ++n) {
		slice("unrelated" + std::to_string(n), 20, 30);
	}
	auto& first = slice("first", 40, 60);
	auto& second = slice("second", 60, 90);
	after(second, first);
	auto& target = slice("target", 90, 95);
	after(target, second);
	for (int attempt = 0; attempt < 2; ++attempt) {
		auto out = solve(input, {.max_events = 3});
		ASSERT_TRUE(out.truncated());
		EXPECT_EQ(out.status(), "PARTIAL");
		EXPECT_FALSE(out.boundaries().empty());
		EXPECT_FALSE(out.critical_path().duration().has_upper_ns());
		ASSERT_EQ(out.edges_size(), 2);
		EXPECT_EQ(out.edges(0).grade(), v1::SEMANTIC);
		EXPECT_EQ(out.edges(1).grade(), v1::SEMANTIC);
		EXPECT_EQ(out.critical_path().duration().lower_ns(), 55u);
		EXPECT_EQ(out.coverage().accepted_events(), 3u);
		input.mutable_events()->SwapElements(0, input.events_size() - 1);
	}
	auto out = solve(input, {.max_input_bytes = target.ByteSizeLong() + second.ByteSizeLong()});
	EXPECT_TRUE(out.truncated());
	ASSERT_GE(out.edges_size(), 1);
	EXPECT_EQ(out.edges(0).grade(), v1::SEMANTIC);
	EXPECT_FALSE(out.has_critical_path_delay_ns());
}

TEST_F(LocalSolver, TargetedSliceKeepsEvidenceButCannotClaimCompletionOrCalibratedBenefit) {
	auto& first = slice("a", 20, 40);
	auto& second = slice("b", 40, 50);
	after(second, first);
	input.set_targeted_slice(true);
	input.set_truncated(true);
	const auto out = solve(input);
	ASSERT_EQ(out.edges_size(), 1);
	EXPECT_EQ(out.edges(0).grade(), v1::SEMANTIC);
	EXPECT_TRUE(out.truncated());
	EXPECT_EQ(out.status(), "PARTIAL");
	EXPECT_FALSE(out.critical_path().duration().has_upper_ns());
	EXPECT_FALSE(out.nodes(0).has_slack_ns());
	v1::Intervention change;
	*change.mutable_event() = first.id();
	change.set_reduction_ns(10);
	EXPECT_FALSE(simulate(input, {change}, true).has_benefit_ns());
}

TEST_F(LocalSolver, SensitiveFactsCannotBeLostOutsideSelectedWindow) {
	auto& first = slice("service", 20, 40);
	auto& second = slice("target", 40, 50);
	after(second, first);
	auto& gap = slice("health", 45, 45);
	gap.mutable_gap()->set_affected_source("service");
	*input.mutable_target() = second.id();
	auto out = solve(input, {.max_events = 2});
	ASSERT_EQ(out.edges_size(), 1);
	EXPECT_EQ(out.edges(0).grade(), v1::UNKNOWN_EVIDENCE);
	EXPECT_TRUE(reason(out, "coverage_gap"));
	input.mutable_events()->RemoveLast();
	*input.add_events() = first;
	input.mutable_events(2)->mutable_execution()->set_kind(v1::CPU_EXECUTION);
	out = solve(input, {.max_events = 2});
	EXPECT_TRUE(reason(out, "conflicting_event_ids"));
	EXPECT_EQ(out.coverage().conflicting_ids(), 1u);
}

TEST_F(LocalSolver, CrossWindowLifecycleCanInvalidateButCannotBecomeWork) {
	auto& first = slice("service", 20, 40);
	auto& second = slice("target", 40, 50);
	after(second, first);
	auto& context = *input.add_lifecycle_context();
	context = first;
	context.mutable_id()->set_source_instance("life");
	stamp(context.mutable_stamp(), 5);
	context.mutable_lifecycle()->set_action(v1::ResourceLifecycle::DESTROY);
	*context.mutable_lifecycle()->mutable_resource() = first.resources(0);
	auto out = solve(input);
	ASSERT_EQ(out.edges_size(), 1);
	EXPECT_EQ(out.edges(0).grade(), v1::UNKNOWN_EVIDENCE);
	EXPECT_TRUE(reason(out, "unverified_resource_lifetime"));
	context.mutable_lifecycle()->set_action(v1::ResourceLifecycle::CREATE);
	out = solve(input);
	EXPECT_EQ(out.edges(0).grade(), v1::SEMANTIC);
	EXPECT_EQ(out.critical_path().duration().upper_ns(), 30u);
}

TEST_F(LocalSolver, EqualBranchesHaveSeparateWitnessPathsAndPreserveCandidateGrade) {
	auto& a = slice("a", 20, 60);
	auto& b = slice("b", 20, 60);
	auto& c = slice("c", 20, 30);
	auto& join = slice("target", 60, 70);
	after(join, a);
	after(join, b);
	auto out = solve(input);
	ASSERT_EQ(out.critical_path().branches_size(), 2);
	ASSERT_EQ(out.ranked_causes_size(), 2);
	EXPECT_EQ(out.ranked_causes(0).event().source_instance(), "a");
	EXPECT_EQ(out.ranked_causes(1).event().source_instance(), "b");
	for (const auto& cause : out.ranked_causes()) {
		EXPECT_EQ(cause.grade(), v1::SEMANTIC);
		ASSERT_EQ(cause.path_size(), 2);
		EXPECT_EQ(cause.path(1).source_instance(), "target");
	}
	after(join, c);
	join.mutable_dependencies(2)->set_relation(v1::INFERRED_ASSOCIATION);
	out = solve(input);
	EXPECT_EQ(out.status(), "PARTIAL");
	ASSERT_EQ(out.ranked_causes_size(), 3);
	EXPECT_EQ(out.ranked_causes(2).grade(), v1::INFERRED);
	EXPECT_FALSE(out.ranked_causes(2).has_attributable_ns());
	EXPECT_EQ(out.root_candidates_size(), 2);
}

TEST_F(LocalSolver, JointReplayMeasuresNonAdditiveEffectsAndSensitivity) {
	auto& a = slice("quota", 20, 60);
	auto& b = slice("io", 20, 60);
	auto& join = slice("target", 60, 70);
	after(join, a);
	after(join, b);
	v1::Intervention one, two;
	*one.mutable_event() = a.id();
	*two.mutable_event() = b.id();
	one.set_reduction_ns(15);
	one.set_minimum_reduction_ns(5);
	one.set_maximum_reduction_ns(20);
	two.set_reduction_ns(15);
	const auto out = simulate(input, {one, two}, true);
	ASSERT_EQ(out.benefit_ns(), 15u);
	ASSERT_EQ(out.effects_size(), 2);
	EXPECT_EQ(out.benefit_bounds().lower_ns(), 5u);
	EXPECT_EQ(out.benefit_bounds().upper_ns(), 15u);
	for (const auto& effect : out.effects()) {
		EXPECT_TRUE(effect.has_standalone_benefit_ns());
		EXPECT_EQ(effect.standalone_benefit_ns(), 0u);
		EXPECT_EQ(effect.marginal_benefit_ns(), 15u);
	}
	one.set_maximum_reduction_ns(50);
	EXPECT_FALSE(simulate(input, {one, two}, true).has_benefit_ns());
}

TEST_F(LocalSolver, CapacityInterventionChangesPoolOnceAndRejectsUnknownDiscipline) {
	auto& a = slice("lockA", 20, 55);
	auto& b = slice("lockB", 55, 85);
	auto& join = slice("target", 85, 85);
	join.mutable_execution()->set_kind(v1::TARGET_BOUNDARY);
	for (auto* service : {&a, &b}) {
		after(join, *service);
		auto& pool = *service->add_resources();
		pool = identity("replay_pool", "io");
		*service->mutable_replay_resource()->mutable_pool() = pool;
		service->mutable_replay_resource()->set_discipline(v1::ReplayResource::FIFO_PRIORITY);
		service->mutable_replay_resource()->set_capacity(1);
	}
	v1::Intervention change;
	*change.mutable_event() = a.id();
	change.set_capacity(2);
	auto out = simulate(input, {change}, true);
	EXPECT_EQ(out.status(), "resource_constrained_prediction");
	EXPECT_EQ(out.benefit_ns(), 30u);
	auto other = change;
	*other.mutable_event() = b.id();
	EXPECT_FALSE(simulate(input, {change, other}, true).has_benefit_ns());
	a.mutable_replay_resource()->clear_discipline();
	EXPECT_FALSE(simulate(input, {change}, true).has_benefit_ns());
}

TEST_F(LocalSolver, CancellationAndDeadlineAreDistinctAndFailClosed) {
	slice("target", 30, 60);
	std::stop_source source;
	source.request_stop();
	const auto cancelled = solve(input, {.stop = source.get_token()});
	EXPECT_EQ(cancelled.status(), "CANCELLED");
	EXPECT_TRUE(reason(cancelled, "cancelled"));
	const auto timeout = solve(input, {.deadline = std::chrono::steady_clock::now()});
	EXPECT_EQ(timeout.status(), "PARTIAL");
	EXPECT_TRUE(timeout.truncated());
	EXPECT_TRUE(reason(timeout, "deadline_exceeded"));
	EXPECT_FALSE(timeout.has_critical_path());
}

TEST_F(LocalSolver, ReferenceIsExplicitAndRequiresCompleteCriticalPath) {
	auto& first = slice("service", 100, 150);
	EXPECT_FALSE(solve(input).has_critical_path_delay_ns());
	const SolveBudget budget{.reference_baseline_ns = 35, .reference_model = "experiment-v2"};
	const auto out = solve(input, budget);
	ASSERT_TRUE(out.has_critical_path_delay_ns());
	EXPECT_EQ(out.critical_path_delay_ns(), 15u);
	EXPECT_EQ(out.reference_baseline_ns(), 35u);
	EXPECT_EQ(out.reference_model(), "experiment-v2");
	first.mutable_execution()->set_predecessors_complete(false);
	EXPECT_FALSE(solve(input, budget).has_critical_path_delay_ns());
}

TEST_F(LocalSolver, ActiveWaitCycleIncludesOwnersAndNeverCombinesDifferentHosts) {
	auto& acquireA = slice("acquire-a", 20, 20);
	auto& acquireB = slice("acquire-b", 21, 21);
	auto& waitA = slice("wait-a", 25, 25);
	auto& waitB = slice("wait-b", 26, 26);
	for (auto* acquired : {&acquireA, &acquireB}) {
		auto& sync = *acquired->mutable_synchronization();
		sync.set_action(v1::Synchronization::ACQUIRE);
		sync.set_outcome(v1::SATISFIED);
		*acquired->mutable_actor() = identity("thread", acquired->id().source_instance());
		*acquired->mutable_resources(0) = identity("lock", acquired->id().source_instance());
	}
	for (auto* waiter : {&waitA, &waitB}) {
		*waiter->mutable_actor() = waiter == &waitA ? acquireA.actor() : acquireB.actor();
		auto& wait = *waiter->mutable_wait();
		wait.set_mode(v1::ALL);
		*wait.add_prerequisites() = waiter == &waitA ? acquireB.resources(0) : acquireA.resources(0);
	}
	auto out = solve(input);
	ASSERT_EQ(out.wait_cycles_size(), 1);
	EXPECT_EQ(out.wait_cycles(0).evidence_refs_size(), 4);
	partition::Trial trial{2};
	EXPECT_EQ(partition::compare(input, {}, trial).SerializeAsString(), out.SerializeAsString());
	EXPECT_EQ(trial.status, partition::Status::ok);
	EXPECT_TRUE(reason(out, "confirmed_wait_for_cycle"));
	for (auto* e : {&acquireA, &acquireB}) {
		e->mutable_resources(0)->set_kind("exclusive_lease");
		e->mutable_synchronization()->set_lease_until_ns(1200);
	}
	for (auto* e : {&waitA, &waitB})
		e->mutable_wait()->mutable_prerequisites(0)->set_kind("exclusive_lease");
	EXPECT_TRUE(reason(solve(input), "confirmed_wait_for_cycle"));
	auto& destroy = slice("destroy", 26, 26);
	*destroy.mutable_lifecycle()->mutable_resource() = acquireB.resources(0);
	destroy.mutable_lifecycle()->set_action(v1::ResourceLifecycle::DESTROY);
	*input.mutable_target() = waitB.id();
	EXPECT_FALSE(reason(solve(input), "confirmed_wait_for_cycle"));
	input.mutable_events()->RemoveLast();
	waitB.mutable_wait()->set_timeout_ns(20);
	out = solve(input);
	ASSERT_EQ(out.wait_cycles_size(), 1);
	EXPECT_EQ(out.wait_cycles(0).reason(), "timeout_exit");
	EXPECT_FALSE(reason(out, "confirmed_wait_for_cycle"));
	waitB.mutable_wait()->clear_timeout_ns();
	waitB.mutable_wait()->set_mode(v1::ANY);
	*waitB.mutable_wait()->add_prerequisites() = identity("lock", "another");
	out = solve(input);
	ASSERT_EQ(out.wait_cycles_size(), 1);
	EXPECT_EQ(out.wait_cycles(0).reason(), "alternative_exit");
	waitB.mutable_wait()->mutable_prerequisites()->RemoveLast();
	out = solve(input);
	EXPECT_TRUE(reason(out, "candidate_wait_for_cycle"));
	acquireA.set_host_id("different");
	waitB.set_host_id("different");
	EXPECT_TRUE(solve(input).wait_cycles().empty());
}

TEST_F(LocalSolver, CrossHostCycleRequiresExplicitJobWideExclusiveOwnership) {
	auto& slot = slice("slot", 16, 16);
	auto& lease = slice("lease", 17, 17);
	auto& first = slice("one", 22, 22);
	auto& second = slice("two", 23, 23);
	for (auto* held : {&slot, &lease}) {
		held->set_host_id(held == &slot ? "left" : "right");
		*held->mutable_actor() = identity("thread", "42");
		held->mutable_actor()->set_scope(held->host_id());
		auto* resource = held->mutable_resources(0);
		resource->set_kind(held == &slot ? "exclusive_slot" : "exclusive_lease");
		resource->set_scope("job");
		auto* ownership = held->mutable_synchronization();
		ownership->set_action(v1::Synchronization::ACQUIRE);
		ownership->set_outcome(v1::SATISFIED);
	}
	for (auto* waiter : {&first, &second}) {
		auto& owner = waiter == &first ? slot : lease;
		waiter->set_host_id(owner.host_id());
		*waiter->mutable_actor() = owner.actor();
		auto& wait = *waiter->mutable_wait();
		wait.set_mode(v1::ALL);
		*wait.add_prerequisites() = waiter == &first ? lease.resources(0) : slot.resources(0);
	}
	EXPECT_FALSE(reason(solve(input), "confirmed_wait_for_cycle"));
	lease.mutable_synchronization()->set_lease_until_ns(1200);
	EXPECT_TRUE(reason(solve(input), "confirmed_wait_for_cycle"));
	auto& prior = *input.add_lifecycle_context();
	prior = lease;
	prior.mutable_id()->set_source_instance("allocator");
	prior.set_host_id("control");
	prior.mutable_stamp()->set_normalized_ns(input.begin_ns() - 1);
	*prior.mutable_lifecycle()->mutable_resource() = lease.resources(0);
	prior.mutable_lifecycle()->set_action(v1::ResourceLifecycle::DESTROY);
	EXPECT_FALSE(reason(solve(input), "confirmed_wait_for_cycle"));
	prior.mutable_lifecycle()->set_action(v1::ResourceLifecycle::CREATE);
	EXPECT_TRUE(reason(solve(input), "confirmed_wait_for_cycle"));
	input.clear_lifecycle_context();
	lease.mutable_stamp()->set_uncertainty_ns(10);
	EXPECT_FALSE(reason(solve(input), "confirmed_wait_for_cycle"));
	lease.mutable_stamp()->set_uncertainty_ns(0);
	first.mutable_wait()->mutable_prerequisites(0)->set_scope("different-job");
	EXPECT_FALSE(reason(solve(input), "confirmed_wait_for_cycle"));
}

TEST_F(LocalSolver, RenewableJobPermitsRequireContinuousAndUnambiguousOwnership) {
	auto permit = identity("exclusive_lease", "allocation");
	permit.set_scope("job");
	auto& held = slice("held", 12, 12);
	*held.mutable_resources(0) = permit;
	*held.mutable_actor() = identity("thread", "allocator");
	held.mutable_synchronization()->set_action(v1::Synchronization::ACQUIRE);
	held.mutable_synchronization()->set_outcome(v1::SATISFIED);
	held.mutable_synchronization()->set_lease_until_ns(100);
	auto& renewed = slice("earlier-source-name", 75, 75);
	*renewed.mutable_actor() = held.actor();
	*renewed.mutable_resources(0) = permit;
	*renewed.mutable_synchronization() = held.synchronization();
	renewed.mutable_synchronization()->set_lease_until_ns(1200);
	auto& stalled = slice("wait", 40, 40);
	*stalled.mutable_actor() = held.actor();
	stalled.mutable_wait()->set_wait_id("stalled");
	stalled.mutable_wait()->set_mode(v1::ALL);
	*stalled.mutable_wait()->add_prerequisites() = permit;
	auto out = solve(input);
	ASSERT_TRUE(reason(out, "confirmed_wait_for_cycle"));
	EXPECT_EQ(out.wait_cycles(0).evidence_refs_size(), 3);

	renewed.mutable_synchronization()->set_lease_until_ns(999);
	EXPECT_FALSE(reason(solve(input), "confirmed_wait_for_cycle"));
	renewed.mutable_synchronization()->set_lease_until_ns(1200);
	stamp(renewed.mutable_stamp(), 101);
	EXPECT_FALSE(reason(solve(input), "confirmed_wait_for_cycle"));
	stamp(renewed.mutable_stamp(), 75);
	renewed.mutable_stamp()->set_uncertainty_ns(25);
	EXPECT_FALSE(reason(solve(input), "confirmed_wait_for_cycle"));
	renewed.mutable_stamp()->set_uncertainty_ns(0);
	renewed.mutable_actor()->set_generation(2);
	EXPECT_FALSE(reason(solve(input), "confirmed_wait_for_cycle"));
	renewed.mutable_actor()->set_generation(1);
	auto& released = slice("release", 101, 101);
	*released.mutable_actor() = held.actor();
	*released.mutable_resources(0) = permit;
	released.mutable_synchronization()->set_action(v1::Synchronization::RELEASE);
	released.mutable_synchronization()->set_outcome(v1::SATISFIED);
	*input.mutable_target() = stalled.id();
	EXPECT_TRUE(solve(input).wait_cycles().empty());
}

TEST_F(LocalSolver, DistributedPermitPoolRequiresEnoughIndependentlyHeldBranches) {
	auto hold = [&](std::string host, uint64_t begin) -> v1::Event& {
		auto& event = slice("hold-" + host, begin, begin);
		event.set_host_id(host);
		*event.mutable_resources(0) = identity("exclusive_slot", host);
		event.mutable_resources(0)->set_scope("job");
		*event.mutable_actor() = identity("thread", "worker");
		event.mutable_actor()->set_scope(host);
		event.mutable_synchronization()->set_action(v1::Synchronization::ACQUIRE);
		event.mutable_synchronization()->set_outcome(v1::SATISFIED);
		return event;
	};
	auto& a = hold("a", 20);
	auto& b = hold("b", 21);
	auto& c = hold("c", 22);
	auto wait = [&](const v1::Event& holder, const v1::Event& dependency) -> v1::Event& {
		auto& event = slice("wait-" + holder.host_id(), 40, 40);
		event.set_host_id(holder.host_id());
		*event.mutable_actor() = holder.actor();
		event.mutable_wait()->set_wait_id("pool-wait");
		event.mutable_wait()->set_mode(v1::ALL);
		*event.mutable_wait()->add_prerequisites() = dependency.resources(0);
		return event;
	};
	wait(b, a);
	auto& waiter = wait(c, a);
	auto& root = wait(a, b);
	auto& pool = *root.mutable_wait();
	pool.set_mode(v1::ANY);
	pool.set_alternatives_complete(true);
	*pool.add_prerequisites() = c.resources(0);
	auto out = solve(input);
	ASSERT_TRUE(reason(out, "confirmed_wait_for_cycle"));
	ASSERT_EQ(out.wait_cycles_size(), 1);
	EXPECT_EQ(out.wait_cycles(0).evidence_refs_size(), 6);
	*pool.add_prerequisites() = b.resources(0);
	EXPECT_FALSE(reason(solve(input), "confirmed_wait_for_cycle"));
	pool.mutable_prerequisites(2)->set_opaque_id("spare");
	EXPECT_FALSE(reason(solve(input), "confirmed_wait_for_cycle"));
	pool.set_mode(v1::QUORUM);
	pool.set_quorum(2);
	EXPECT_TRUE(reason(solve(input), "confirmed_wait_for_cycle"));
	pool.set_alternatives_complete(false);
	EXPECT_FALSE(reason(solve(input), "confirmed_wait_for_cycle"));
	pool.set_alternatives_complete(true);
	waiter.mutable_wait()->set_timeout_ns(10);
	EXPECT_FALSE(reason(solve(input), "confirmed_wait_for_cycle"));
	waiter.mutable_wait()->clear_timeout_ns();
	SolveBudget limit;
	limit.max_edges = 2;
	out = solve(input, limit);
	EXPECT_TRUE(out.truncated());
	EXPECT_FALSE(reason(out, "confirmed_wait_for_cycle"));
	auto& created = slice("pool-created", 12, 12);
	created.set_host_id("coordinator");
	created.mutable_lifecycle()->set_action(v1::ResourceLifecycle::CREATE);
	*created.mutable_lifecycle()->mutable_resource() = b.resources(0);
	*input.mutable_target() = root.id();
	EXPECT_TRUE(reason(solve(input), "confirmed_wait_for_cycle"));
	created.mutable_lifecycle()->set_action(v1::ResourceLifecycle::DESTROY);
	stamp(created.mutable_stamp(), 75);
	EXPECT_FALSE(reason(solve(input), "confirmed_wait_for_cycle"));
	created.mutable_lifecycle()->set_action(v1::ResourceLifecycle::CREATE);
	stamp(created.mutable_stamp(), 12);
	auto& resolved = slice("resolved", 40, 50);
	resolved.set_host_id(waiter.host_id());
	*resolved.mutable_actor() = waiter.actor();
	*resolved.mutable_wait() = waiter.wait();
	stamp(resolved.mutable_wait()->mutable_end(), 50);
	resolved.mutable_wait()->set_outcome(v1::CANCELLED);
	*input.mutable_target() = root.id();
	EXPECT_FALSE(reason(solve(input), "confirmed_wait_for_cycle"));
}

TEST_F(LocalSolver, NestedLosingGateRecomputesBothWinnersAndRejectsMissingProof) {
	auto& a = slice("a", 10, 80);
	auto& b = slice("b", 10, 100);
	auto& c = slice("c", 10, 60);
	*a.mutable_resources(0) = identity("execution_fence", "a");
	*b.mutable_resources(0) = identity("execution_fence", "b");
	*c.mutable_resources(0) = identity("execution_fence", "c");
	auto make = [&](std::string name, uint64_t finish, const v1::Event& first,
	                const v1::Event& second) -> v1::Event& {
		auto& target = slice(name, 10, finish);
		*target.mutable_resources(0) = identity("execution_fence", name);
		auto& wait = *target.mutable_wait();
		wait.set_wait_id(name);
		wait.set_mode(v1::ANY);
		wait.set_outcome(v1::SATISFIED);
		wait.set_completion_relation(v1::EXECUTION_ORDER);
		stamp(wait.mutable_end(), finish);
		auto& gate = *wait.mutable_replay_gate();
		gate.set_no_cancellation(true);
		gate.set_equivalent(true);
		gate.set_complete(true);
		for (auto* e : {&first, &second}) {
			*target.add_resources() = e->resources(0);
			*wait.add_prerequisites() = e->resources(0);
			*gate.add_candidates() = e->id();
		}
		after(target, first);
		return target;
	};
	auto& inner = make("inner", 80, a, b);
	make("outer", 60, c, inner);
	v1::Intervention change;
	*change.mutable_event() = b.id();
	change.set_reduction_ns(70);
	CalibrationCheck check{true, .01, 50,
	                       CalibrationScope{"tenant", "job", "outer", 1, 4, scenario_key({change}), false, true}};
	auto replay = simulate(input, {change}, check);
	ASSERT_TRUE(replay.has_benefit_ns()) << replay.DebugString();
	EXPECT_EQ(replay.benefit_ns(), 30u);
	inner.mutable_wait()->mutable_replay_gate()->set_complete(false);
	EXPECT_EQ(simulate(input, {change}, check).status(), "unsupported_winner_change");
}

TEST_F(LocalSolver, ReplayClosedWaitReselectsWinner) {
	auto& first = slice("first", 10, 50);
	auto& second = slice("second", 10, 70);
	*second.mutable_resources(0) = identity("execution_fence", "other");
	auto& target = slice("wait", 10, 50);
	*target.add_resources() = second.resources(0);
	auto& wait = *target.mutable_wait();
	wait.set_wait_id("first_usable");
	wait.set_mode(v1::ANY);
	wait.set_outcome(v1::SATISFIED);
	wait.set_completion_relation(v1::EXECUTION_ORDER);
	stamp(wait.mutable_end(), 50);
	auto& gate = *wait.mutable_replay_gate();
	gate.set_no_cancellation(true);
	gate.set_equivalent(true);
	gate.set_complete(true);
	for (auto* e : {&first, &second}) {
		*wait.add_prerequisites() = e->resources(0);
		*gate.add_candidates() = e->id();
	}
	after(target, first);
	v1::Intervention change;
	*change.mutable_event() = second.id();
	change.set_reduction_ns(40);
	CalibrationCheck check{true, .01, 40,
	                       CalibrationScope{"tenant", "job", "wait", 1, 4, scenario_key({change}), false, true}};
	auto replay = simulate(input, {change}, check);
	ASSERT_TRUE(replay.has_benefit_ns()) << replay.DebugString() << solve(input).DebugString();
	EXPECT_EQ(replay.benefit_ns(), 20);
	gate.set_no_cancellation(false);
	EXPECT_EQ(simulate(input, {change}, check).status(), "unsupported_winner_change");
	gate.set_cancellation_barrier_ns(5);
	stamp(wait.mutable_end(), 55);
	check.observed_baseline_ns = 45;
	wait.set_timeout_ns(60);
	auto with_cancel = simulate(input, {change}, check);
	ASSERT_TRUE(with_cancel.has_benefit_ns()) << with_cancel.DebugString();
	EXPECT_EQ(with_cancel.benefit_ns(), 20);
	for (const auto* e : {&first, &second}) {
		auto& cost = *gate.add_winner_costs();
		*cost.mutable_winner() = e->id();
		cost.set_cancellation_ns(e == &first ? 5 : 12);
	}
	auto variable = simulate(input, {change}, check);
	ASSERT_TRUE(variable.has_benefit_ns()) << variable.DebugString();
	EXPECT_EQ(variable.benefit_ns(), 13);
	gate.mutable_winner_costs(1)->set_cancellation_ns(80);
	EXPECT_FALSE(simulate(input, {change}, check).has_benefit_ns());
	gate.set_timeout_exit_ns(3);
	auto timed = simulate(input, {change}, check);
	EXPECT_EQ(timed.scenario_ns(), 63u) << timed.DebugString();
	gate.clear_winner_costs();
	gate.clear_timeout_exit_ns();
	wait.set_timeout_ns(44);
	EXPECT_FALSE(simulate(input, {change}, check).has_benefit_ns());
	wait.clear_timeout_ns();
	gate.clear_cancellation_barrier_ns();
	gate.set_no_cancellation(true);
	wait.set_mode(v1::QUORUM);
	wait.set_quorum(2);
	stamp(wait.mutable_end(), 70);
	after(target, second);
	check.observed_baseline_ns = 60;
	EXPECT_EQ(simulate(input, {change}, check).benefit_ns(), 20);
	*gate.mutable_candidates(1) = first.id();
	EXPECT_FALSE(simulate(input, {change}, check).has_benefit_ns());
}

TEST_F(LocalSolver, QueuedWaitRequiresBaselineAndRecomputesDeadlineOnCapacityChange) {
	auto& first = slice("a", 10, 50);
	auto& second = slice("b", 50, 70);
	*second.mutable_resources(0) = identity("execution_fence", "other");
	for (auto* e : {&first, &second}) {
		e->set_replay_release_ns(0);
		auto& spec = *e->mutable_replay_resource();
		*spec.mutable_pool() = *e->add_resources() = identity("replay_pool", "disk");
		spec.set_capacity(1);
		spec.set_discipline(v1::ReplayResource::FIFO_PRIORITY);
		spec.set_members_complete(true);
		spec.set_initially_empty(true);
		spec.set_no_external_occupancy(true);
		spec.set_non_preemptive(true);
		spec.set_service_excludes_queueing(true);
	}
	auto& target = slice("wait", 10, 50);
	*target.add_resources() = second.resources(0);
	auto& wait = *target.mutable_wait();
	wait.set_wait_id("queued");
	wait.set_mode(v1::ANY);
	wait.set_outcome(v1::SATISFIED);
	wait.set_completion_relation(v1::EXECUTION_ORDER);
	stamp(wait.mutable_end(), 50);
	wait.set_timeout_ns(45);
	auto& gate = *wait.mutable_replay_gate();
	gate.set_no_cancellation(true);
	gate.set_equivalent(true);
	gate.set_complete(true);
	for (auto* e : {&first, &second}) {
		*wait.add_prerequisites() = e->resources(0);
		*gate.add_candidates() = e->id();
	}
	after(target, first);
	v1::Intervention change;
	*change.mutable_event() = first.id();
	change.set_capacity(2);
	CalibrationCheck check{true, .01, 40,
	                       CalibrationScope{"tenant", "job", "wait", 1, 4, scenario_key({change}), false, true}};
	auto sim = simulate(input, {change}, check);
	ASSERT_TRUE(sim.has_benefit_ns()) << sim.DebugString();
	EXPECT_EQ(sim.benefit_ns(), 20);
	stamp(second.mutable_stamp(), 49);
	EXPECT_EQ(simulate(input, {change}, check).status(), "queue_baseline_mismatch");
	stamp(second.mutable_stamp(), 50);
	second.mutable_replay_resource()->set_members_complete(false);
	EXPECT_FALSE(simulate(input, {change}, check).has_benefit_ns());
}

TEST_F(LocalSolver, MultipathImpactPreservesSlowerCompetitorAndBoundsDelay) {
	auto& source = slice("cpu-task", 100, 170);
	auto cpu = identity("cpu", "0");
	*source.add_resources() = cpu;
	auto& controls = *source.mutable_delay_controls();
	controls.set_context_digest(std::string(64, 'a'));
	controls.set_independent(true);
	int index = 0;
	for (auto* ref : {controls.mutable_before(), controls.mutable_local(), controls.mutable_peer(),
	                  controls.mutable_healthy_device()}) {
		auto& control = slice("control" + std::to_string(index), index ? 110 : 15, index ? 140 : 45);
		if (index >= 2)
			control.set_host_id("remote" + std::to_string(index));
		auto& r = *control.add_resources();
		r = identity("cpu", std::to_string(index));
		r.set_scope(control.host_id());
		control.mutable_delay_controls()->set_context_digest(controls.context_digest());
		*ref = control.id();
		++index;
	}
	auto& earlier = slice("other", 100, 150);
	*earlier.add_resources() = cpu;
	auto& target = slice("boundary", 170, 170);
	target.mutable_execution()->set_kind(v1::TARGET_BOUNDARY);
	after(target, earlier);
	after(target, source);
	v1::ImpactFilter filter;
	*filter.mutable_resource() = cpu;
	filter.set_input_cutoff_ns(input.end_ns());
	auto out = solve_impact(input, filter, {});
	ASSERT_EQ(out.impact_summary().targets_size(), 1) << out.DebugString();
	const auto& t = out.impact_summary().targets(0);
	EXPECT_EQ(t.paths_size(), 2);
	EXPECT_EQ(t.strongest_claim(), "L2") << t.DebugString();
	EXPECT_EQ(t.delay_ns().upper_ns(), 20);
	ASSERT_GT(out.candidate_scans(), static_cast<size_t>(input.events_size()));
	ASSERT_GT(out.witness_bytes(), 0u);
	for (const auto& budget : {SolveBudget{.max_candidate_scans = out.candidate_scans() - 1},
	                           SolveBudget{.max_witness_bytes = out.witness_bytes() - 1}}) {
		const auto partial = solve_impact(input, filter, budget);
		EXPECT_TRUE(partial.truncated());
		EXPECT_EQ(partial.status(), "PARTIAL");
		EXPECT_EQ(partial.impact_summary().filter().SerializeAsString(), filter.SerializeAsString());
		EXPECT_TRUE(partial.impact_summary().targets().empty());
		EXPECT_LE(partial.candidate_scans(), budget.max_candidate_scans);
		EXPECT_LE(partial.witness_bytes(), budget.witness_limit());
	}
	controls.set_independent(false);
	EXPECT_EQ(solve_impact(input, filter, {}).impact_summary().targets(0).strongest_claim(), "L1");
}

TEST_F(LocalSolver, ProbePlanSelectionIncludesOnlyParticipatingHosts) {
	auto& a = slice("a", 20, 60);
	auto& b = slice("b", 60, 90);
	a.set_host_id("secondary");
	after(b, a);
	b.mutable_dependencies(0)->set_relation(v1::OBSERVED_ASSOCIATION);
	for (const auto* host : {"secondary", "host", "irrelevant"}) {
		auto& snap = slice(std::string("cap-") + host, 12, 12);
		snap.set_host_id(host);
		auto* probe = snap.mutable_capabilities()->add_sources();
		probe->set_name("cpu");
		probe->set_configurable(true);
		probe->set_estimated_events_per_second(1);
		probe->add_resolves("association_only");
	}
	*input.mutable_target() = b.id();
	const auto out = solve(input);
	ASSERT_EQ(out.probe_plans_size(), 2);
	EXPECT_TRUE(out.has_suggested_probe_plan());
	EXPECT_EQ(out.probe_plans(0).host(), "host");
	EXPECT_EQ(out.probe_plans(1).host(), "secondary");
}

TEST_F(LocalSolver, VerifiedThrottleIsLocalEvidenceAndDoesNotDoubleCountRunnableTime) {
	auto& quota = slice("throttle", 20, 60);
	auto& queue = slice("runnable", 40, 80);
	queue.mutable_execution()->set_kind(v1::CPU_RUNNABLE);
	*queue.mutable_actor() = identity("thread", "task");
	for (auto* event : {&quota, &queue}) {
		auto* throttle = event->add_resources();
		*throttle = identity("cfs_rq_throttle", "12:2");
		throttle->set_generation(20);
		*event->add_resources() = identity("cgroup_cpu", "12");
		auto& cpu = *event->add_resources();
		cpu = identity("cpu", "2");
		cpu.set_partial(true);
	}
	auto out = solve(input);
	EXPECT_EQ(out.critical_path().duration().lower_ns(), 40u);
	ASSERT_EQ(out.edges_size(), 1);
	EXPECT_EQ(out.edges(0).grade(), v1::OBSERVED);
	EXPECT_EQ(out.edges(0).reason(), "verified_cfs_rq_overlap");
	ASSERT_EQ(out.nodes_size(), 2);
	EXPECT_EQ(out.nodes(0).cpu(), 2u);
	EXPECT_TRUE(out.nodes(0).has_actor());
	quota.mutable_resources(1)->set_generation(2);
	EXPECT_TRUE(solve(input).edges().empty());
}

TEST_F(LocalSolver, DistributedRunsRecoverOnlyProvenInteriorExits) {
	auto& first = slice("a", 20, 30);
	auto& middle = slice("a", 40, 46);
	middle.mutable_id()->set_sequence(2);
	after(middle, first);
	auto& last = slice("a", 50, 59);
	last.mutable_id()->set_sequence(3);
	after(last, middle);
	auto& branch = slice("a", 60, 63);
	branch.mutable_id()->set_sequence(4);
	after(branch, first);
	*input.mutable_target() = branch.id();
	auto cold = solve(input);
	ASSERT_EQ(cold.status(), "COMPLETE");
	auto build = [&] {
		partition::WindowGraph graph;
		auto part = partition::index_leaf(input, 0, 16, {});
		partition::compress_runs(input, part, {});
		part.set_evidence_digest(sha256_hex(input.SerializeAsString()));
		EXPECT_TRUE(graph.append(part, {}));
		return graph;
	};
	auto graph = build();
	auto projected = input;
	projected.clear_events();
	EXPECT_FALSE(graph.fold(projected, {}));
	auto load = [&](const auto&) { return input.SerializeAsString(); };
	EXPECT_FALSE(graph.expose(input.target(), {}, load, 1));
	EXPECT_FALSE(graph.expose(input.target(), {}, [](const auto&) { return "bad"; }, 1 << 20));
	ASSERT_TRUE(graph.expose(input.target(), {}, load, 1 << 20));
	auto result = graph.fold(projected, {});
	ASSERT_TRUE(result);
	EXPECT_EQ(result->critical_path().duration().SerializeAsString(),
	          cold.critical_path().duration().SerializeAsString());
	EXPECT_EQ(result->critical_path().duration().upper_ns(), 13u);
	auto registered = projected;
	registered.clear_events();
	SolveBudget registry;
	for (int i = 0; i < 1024; ++i) {
		const auto id = std::to_string(i);
		registry.device_sources.push_back({input.job_id(), "host-" + std::to_string(i / 8), "gpu-" + id, 1,
		                                   "activity-" + id, 1, "owner-" + id});
	}
	const auto disjoint = graph.fold(registered, registry);
	ASSERT_TRUE(disjoint);
	EXPECT_EQ(disjoint->SerializeAsString(), result->SerializeAsString());
	registry.device_sources.back().attestor = first.id().source_instance();
	registered.clear_events();
	EXPECT_FALSE(graph.fold(registered, registry));
	projected.clear_events();
	*projected.mutable_target() = middle.id();
	ASSERT_TRUE(graph.expose(projected.target(), {}, load, 1 << 20));
	auto interior = graph.fold(projected, {});
	ASSERT_TRUE(interior);
	EXPECT_EQ(interior->critical_path().duration().upper_ns(), 16u);
	branch.mutable_id()->set_sequence(5);
	*input.mutable_target() = branch.id();
	projected.clear_events();
	*projected.mutable_target() = branch.id();
	graph = build();
	ASSERT_TRUE(graph.expose(input.target(), {}, load, 1 << 20));
	EXPECT_FALSE(graph.fold(projected, {}));
}

TEST_F(LocalSolver, DistributedRunsPreserveAllTiedWinnersAcrossLayouts) {
	auto& left = slice("a", 20, 30);
	auto& right = slice("b", 20, 30);
	auto& join = slice("c", 40, 50);
	after(join, left);
	after(join, right);
	auto& target = slice("c", 60, 64);
	target.mutable_id()->set_sequence(2);
	after(target, join);
	*input.mutable_target() = target.id();
	auto cold = solve(input);
	ASSERT_EQ(cold.status(), "COMPLETE");
	for (unsigned count : {1, 2, 8, 32, 320}) {
		partition::WindowGraph graph;
		std::vector<v1::WindowInput> pieces(count);
		for (auto& piece : pieces) {
			piece = input;
			piece.clear_events();
		}
		for (int i = 0; i < input.events_size(); ++i)
			*pieces[(i * 13 + 1) % count].add_events() = input.events(i);
		for (unsigned i = 0; i < count; ++i) {
			auto leaf = partition::index_leaf(pieces[i], i, 1, {});
			partition::compress_runs(pieces[i], leaf, {});
			ASSERT_TRUE(graph.append(leaf, {}));
		}
		auto projected = input;
		projected.clear_events();
		auto out = graph.fold(projected, {});
		ASSERT_TRUE(out) << count;
		EXPECT_EQ(out->clock_quality(), cold.clock_quality());
		EXPECT_EQ(out->critical_path().duration().SerializeAsString(),
		          cold.critical_path().duration().SerializeAsString());
		EXPECT_EQ(out->root_candidates_size(), 2);
		EXPECT_EQ(out->root_candidates_size(), cold.root_candidates_size());
		std::set<std::string> roots;
		for (auto& root : out->root_candidates())
			roots.insert(root.SerializeAsString());
		for (auto& root : cold.root_candidates())
			EXPECT_TRUE(roots.contains(root.SerializeAsString()));
	}
	target.mutable_stamp()->set_uncertainty_ns(1);
	auto leaf = partition::index_leaf(input, 0, 1, {});
	partition::compress_runs(input, leaf, {});
	EXPECT_TRUE(leaf.runs().empty());
}
TEST_F(LocalSolver, WarmCacheMatchesColdSolveAfterScopedChangesAndLateLoss) {
	auto& left = slice("left", 20, 30);
	auto& right = slice("right", 30, 40);
	after(right, left);
	IncrementalSolver solver;
	auto compare = [&] { EXPECT_EQ(solver.solve(input).SerializeAsString(), solve(input).SerializeAsString()); };
	compare();
	EXPECT_EQ(solver.reused_nodes(), 0u);
	input.set_revision(5);
	compare();
	EXPECT_EQ(solver.reused_nodes(), 2u);
	auto& unrelated = slice("other", 80, 90);
	unrelated.clear_resources();
	*input.mutable_target() = right.id();
	compare();
	EXPECT_EQ(solver.reused_nodes(), 2u);
	stamp(left.mutable_execution()->mutable_end(), 31);
	compare();
	EXPECT_EQ(solver.reused_nodes(), 0u);
	unrelated.mutable_gap()->set_affected_source("left");
	compare();
	EXPECT_EQ(solver.reused_nodes(), 0u);
	input.set_tenant("another");
	compare();
	EXPECT_EQ(solver.reused_nodes(), 0u);
}

TEST_F(LocalSolver, UnrelatedOpenWaitDoesNotConsumeTargetBudget) {
	auto& target = slice("target", 20, 40);
	auto& wait = slice("unrelated", 30, 30);
	*wait.mutable_actor() = identity("thread", "stranded");
	wait.mutable_wait()->set_mode(v1::ALL);
	*wait.mutable_wait()->add_prerequisites() = identity("thread", "stranded");
	*input.mutable_target() = target.id();
	auto out = solve(input, {.max_edges = 0});
	EXPECT_EQ(out.status(), "COMPLETE");
	EXPECT_TRUE(out.wait_cycles().empty());
	EXPECT_FALSE(out.truncated());
}

TEST_F(LocalSolver, LocalResourceIndexCanProveAdjacentOrderOnlyWithUniqueProducer) {
	auto& other = slice("other", 15, 20);
	other.clear_resources();
	auto& before = slice("previous", 20, 30);
	auto& target = slice("target", 30, 40);
	for (auto* e : {&before, &target}) {
		e->clear_resources();
		*e->mutable_actor() = identity("thread", "worker");
		e->mutable_execution()->set_kind(v1::CPU_EXECUTION);
	}
	auto out = solve(input, {.max_events = 2});
	ASSERT_EQ(out.edges_size(), 1);
	EXPECT_EQ(out.edges(0).grade(), v1::SEMANTIC);
	EXPECT_EQ(out.status(), "PARTIAL");
	auto& duplicate = *input.add_events();
	duplicate = before;
	duplicate.mutable_id()->set_source_instance("ambiguous");
	out = solve(input, {.max_events = 2});
	EXPECT_TRUE(std::ranges::none_of(out.edges(), [](const auto& e) { return e.grade() == v1::SEMANTIC; }));
}

TEST_F(LocalSolver, QuotaIntervalLookupIncludesNestedOverlapsAndExcludesLaterWork) {
	auto& later = slice("later", 70, 75);
	auto& enclosing = slice("enclosing", 20, 90);
	auto& queue = slice("queue", 30, 45);
	for (auto* e : {&later, &enclosing, &queue}) {
		*e->add_resources() = identity("cgroup_cpu", "cg");
		*e->add_resources() = identity("cpu_stat_delta", "interval");
	}
	queue.mutable_execution()->set_kind(v1::CPU_RUNNABLE);
	auto out = solve(input);
	ASSERT_EQ(out.edges_size(), 1);
	EXPECT_EQ(out.edges(0).prerequisite().source_instance(), "enclosing");
	EXPECT_EQ(out.edges(0).grade(), v1::INFERRED);
}

TEST_F(LocalSolver, CandidateScansSpanNodesAndWarmCacheWithoutPublishingAPartialWinner) {
	auto& root = slice("root", 10, 20);
	auto& branch = slice("branch", 20, 30);
	auto& target = slice("target", 30, 40);
	after(branch, root);
	after(target, branch);
	IncrementalSolver solver;
	const auto complete = solver.solve(input, {.max_candidate_scans = 2});
	ASSERT_EQ(complete.status(), "COMPLETE");
	EXPECT_EQ(complete.candidate_scans(), 2u);
	const SolveBudget tiny{.max_candidate_scans = 1};
	const auto out = solver.solve(input, tiny);
	EXPECT_EQ(out.SerializeAsString(), solve(input, tiny).SerializeAsString());
	EXPECT_EQ(out.candidate_scans(), 1u);
	EXPECT_TRUE(out.truncated());
	EXPECT_TRUE(reason(out, "candidate_scan_budget_exhausted"));
	EXPECT_EQ(out.status(), "PARTIAL");
	EXPECT_FALSE(out.boundaries().empty());
	EXPECT_FALSE(out.evidence_gaps().empty());
	EXPECT_FALSE(out.has_critical_path());
	EXPECT_TRUE(out.root_candidates().empty());
	ASSERT_EQ(out.edges_size(), 1);
	EXPECT_EQ(key(out.edges(0).dependent()), key(target.id()));
	EXPECT_EQ(out.edges(0).grade(), v1::OBSERVED);
	EXPECT_EQ(solver.solve(input).SerializeAsString(), complete.SerializeAsString());
}

TEST_F(LocalSolver, RejectedOverlapsConsumeCandidateBudgetBeforeEdgeEmission) {
	for (int i = 0; i < 24; ++i) {
		auto& request = slice("block" + std::to_string(i), 30, 50);
		*request.mutable_resources(0) = identity("block_request", "q:30");
		*request.add_resources() = identity("bio", "op");
	}
	auto& service = slice("bio_wait", 20, 60);
	*service.mutable_resources(0) = identity("bio", "op");
	const auto report = solve(input, {.max_candidate_scans = 3});
	EXPECT_TRUE(reason(report, "candidate_scan_budget_exhausted"));
	EXPECT_EQ(report.candidate_scans(), 3u);
	EXPECT_FALSE(report.has_critical_path());
	ASSERT_FALSE(report.nodes().empty());
	EXPECT_EQ(key(report.nodes(0).event()), key(service.id()));
	std::reverse(input.mutable_events()->begin(), input.mutable_events()->end());
	EXPECT_EQ(solve(input, {.max_candidate_scans = 3}).SerializeAsString(), report.SerializeAsString());
}

TEST_F(LocalSolver, ProofLimitCountsBranchesAndPreservesOnlyObservedDirectEvidence) {
	auto& root = slice("root", 10, 20);
	auto& target = slice("target", 20, 30);
	after(target, root);
	const auto full = solve(input);
	ASSERT_GT(full.witness_bytes(), full.edges(0).ByteSizeLong());
	EXPECT_EQ(solve(input, {.max_witness_bytes = full.witness_bytes()}).SerializeAsString(),
	          full.SerializeAsString());
	const auto out = solve(input, {.max_witness_bytes = full.witness_bytes() - 1});
	EXPECT_TRUE(reason(out, "witness_byte_budget_exhausted"));
	EXPECT_LT(out.witness_bytes(), full.witness_bytes());
	EXPECT_TRUE(out.truncated());
	EXPECT_FALSE(out.has_critical_path());
	ASSERT_EQ(out.edges_size(), 1);
	EXPECT_EQ(out.edges(0).grade(), v1::OBSERVED);
	EXPECT_FALSE(out.edges(0).has_separation());
	const auto zero = solve(input, {.max_witness_bytes = 0});
	EXPECT_TRUE(reason(zero, "witness_byte_budget_exhausted"));
	EXPECT_EQ(zero.witness_bytes(), 0u);
	EXPECT_TRUE(zero.edges().empty());
	EXPECT_EQ(zero.candidate_scans(), 1u);
}

TEST_F(LocalSolver, EarlierCompletionSemanticsNeedTheOriginalSolver) {
	slice("root", 10, 20);
	SolveBudget reader;
	pin_solver_policy(input, reader);
	seal_snapshot(input, input.end_ns());
	EXPECT_TRUE(restore_solver_policy(input, reader));
	input.mutable_solver_policy()->set_algorithm_version("graph-v4");
	seal_snapshot(input, input.end_ns());
	EXPECT_FALSE(restore_solver_policy(input, reader));
}

TEST_F(LocalSolver, SealedScanAndWitnessLimitsCannotExpandReaderCaps) {
	slice("root", 10, 20);
	SolveBudget pinned{.max_candidate_scans = 17, .max_witness_bytes = 123};
	pin_solver_policy(input, pinned);
	seal_snapshot(input, input.end_ns());
	SolveBudget reader;
	ASSERT_TRUE(restore_solver_policy(input, reader));
	EXPECT_EQ(reader.max_candidate_scans, 17u);
	EXPECT_EQ(reader.witness_limit(), 123u);
	reader.max_candidate_scans = 16;
	EXPECT_FALSE(restore_solver_policy(input, reader));
	reader = pinned;
	reader.max_witness_bytes = 122;
	EXPECT_FALSE(restore_solver_policy(input, reader));
	input.mutable_solver_policy()->clear_max_candidate_scans();
	input.mutable_solver_policy()->clear_max_witness_bytes();
	seal_snapshot(input, input.end_ns());
	ASSERT_TRUE(restore_solver_policy(input, reader));
	EXPECT_EQ(reader.witness_limit(), 122u);
	EXPECT_EQ(SolveBudget{}.witness_limit(), 2u << 20);
	EXPECT_EQ(SolveBudget{}.max_candidate_scans, 400000u);
}

TEST_F(LocalSolver, ResultByteBudgetKeepsConnectedEvidenceAndNoCompleteMetrics) {
	auto& root = slice("root", 10, 20);
	const v1::Event* previous = &root;
	for (int i = 0; i < 100; ++i) {
		auto& next = slice(std::to_string(i), 20 + i, 21 + i);
		after(next, *previous);
		previous = &next;
	}
	auto out = solve(input, {.reference_baseline_ns = 50, .reference_model = "v1", .max_result_bytes = 2048});
	EXPECT_EQ(out.status(), "PARTIAL");
	EXPECT_LE(out.ByteSizeLong(), 2048u);
	EXPECT_LE(out.witness_bytes(), 512u);
	EXPECT_TRUE(out.truncated());
	EXPECT_FALSE(out.has_critical_path_delay_ns());
	ASSERT_GT(out.edges_size(), 0);
	EXPECT_EQ(out.edges(0).dependent().source_instance(), "99");
	for (const auto& edge : out.edges()) {
		for (const auto& ref : edge.evidence_refs()) {
			EXPECT_TRUE(std::ranges::any_of(out.nodes(), [&](const auto& node) {
				return key(node.event()) == key(ref) && !node.has_slack_ns();
			}));
		}
	}
}

TEST_F(LocalSolver, BranchEnumerationIsBoundedAcrossRepeatedDiamonds) {
	const auto* previous = &slice("root", 10, 15);
	for (int level = 0; level < 20; ++level) {
		const auto start = 15 + 2 * level;
		auto& left = slice("left" + std::to_string(level), start, start + 1);
		auto& right = slice("right" + std::to_string(level), start, start + 1);
		auto& join = slice("join" + std::to_string(level), start + 1, start + 2);
		after(left, *previous);
		after(right, *previous);
		after(join, left);
		after(join, right);
		previous = &join;
	}
	const auto out = solve(input, {.max_branches = 3});
	ASSERT_EQ(out.critical_path().branches_size(), 3);
	EXPECT_TRUE(out.critical_path().branches_truncated());
	EXPECT_EQ(out.critical_path().critical_nodes_size(), 61);
	EXPECT_EQ(out.critical_path().duration().upper_ns(), 45u);
}

TEST_F(LocalSolver, RootAmplificationExcludesTheRootDeviceAndRequiresTrustedCompleteCoverage) {
	auto& queue = slice("queue", 20, 60);
	queue.mutable_execution()->set_kind(v1::CPU_RUNNABLE);
	*queue.mutable_actor() = identity("thread", "worker");
	auto& arrival = slice("arrival", 60, 60);
	*arrival.mutable_actor() = queue.actor();
	auto& ready = slice("ready", 65, 65);
	auto& peer = slice("peer", 90, 90);
	peer.set_host_id("node2");
	for (auto* event : {&arrival, &ready, &peer}) {
		event->set_point_predecessors_complete(true);
		auto& group = *event->add_resources();
		group = identity("collective_group", "group");
		group.set_scope("job");
		if (event != &arrival) {
			auto& link = *event->add_resources();
			link = identity("collective_transfer", "xfer");
			link.set_scope("job");
		}
		auto& c = *event->mutable_collective();
		c.set_group_uuid("group");
		c.set_membership_epoch(1);
		c.set_sequence_namespace("test");
		c.set_sequence(2);
		c.set_rank(event == &peer ? 1 : 0);
		c.add_members(0);
		c.add_members(1);
		c.set_phase(event == &arrival ? v1::HOST_ARRIVAL : (event == &ready ? v1::DEVICE_READY : v1::TRANSFER));
		c.mutable_operation()->set_name("allreduce");
		c.mutable_operation()->set_dtype("float32");
		c.mutable_operation()->set_count(32);
		*c.mutable_device() = identity("gpu", event == &peer ? "gpu1" : "gpu0");
	}
	auto& measured = slice("measured", 40, 60);
	measured.set_host_id("node2");
	auto& stall = *measured.mutable_device_stall();
	*stall.mutable_upstream_phase() = ready.id();
	*stall.mutable_blocked_phase() = peer.id();
	stamp(stall.mutable_end(), 60);
	stall.set_activity_coverage_complete(true);
	*stall.mutable_device() = peer.collective().device();
	*stall.mutable_physical_device() = stall.device();
	*input.mutable_target() = peer.id();
	const SolveBudget baseline{.reference_baseline_ns = 30, .reference_model = "isolated-control"};
	auto out = solve(input, baseline);
	ASSERT_EQ(out.status(), "COMPLETE");
	EXPECT_FALSE(out.has_peer_gpu_impact_ns());
	EXPECT_EQ(out.critical_path_delay_ns(), 10u);
	EXPECT_FALSE(out.has_amplification());
	stall.set_activity_coverage_complete(false);
	EXPECT_FALSE(solve(input, baseline).has_amplification());
	stall.set_activity_coverage_complete(true);
	peer.set_host_id("host");
	measured.set_host_id("host");
	*ready.mutable_collective()->mutable_device() = peer.collective().device();
	out = solve(input, baseline);
	EXPECT_FALSE(out.has_peer_gpu_impact_ns());
	EXPECT_FALSE(out.has_amplification());
}

TEST_F(LocalSolver, ResourceReplayRejectsUnmodeledPoolMembers) {
	auto& omitted = slice("omitted", 10, 20);
	auto& target = slice("target", 20, 60);
	for (auto* service : {&omitted, &target}) {
		auto& pool = *service->add_resources();
		pool = identity("replay_pool", "io");
		*service->mutable_replay_resource()->mutable_pool() = pool;
		service->mutable_replay_resource()->set_discipline(v1::ReplayResource::FIFO_PRIORITY);
		service->mutable_replay_resource()->set_capacity(1);
	}
	v1::Intervention change;
	*change.mutable_event() = target.id();
	change.set_capacity(2);
	const auto out = simulate(input, {change}, true);
	EXPECT_FALSE(out.has_benefit_ns());
	EXPECT_EQ(out.status(), "incomplete_resource_pool");
}

TEST_F(LocalSolver, ReplayUsesCalibratedServiceSlicesForQuotaLockAndIo) {
	auto& quota = slice("quota", 10, 40);
	*quota.add_resources() = identity("cfs_rq_throttle", "32:1");
	auto& lock = slice("owner", 40, 65);
	*lock.add_resources() = identity("lock", "mutex");
	auto& io = slice("service", 65, 95);
	*io.add_resources() = identity("block_request", "request");
	after(lock, quota);
	after(io, lock);
	std::vector<v1::Intervention> changes;
	for (auto* task : {&quota, &lock, &io}) {
		auto& change = changes.emplace_back();
		*change.mutable_event() = task->id();
		change.set_reduction_ns(10);
	}
	const auto out = simulate(input, changes, CalibrationCheck{true, 0.1, 85});
	ASSERT_EQ(out.benefit_ns(), 30u);
	EXPECT_EQ(out.scenario_ns(), 55u);
	for (const auto* label : {"fixed_quota_delay_slice", "fixed_lock_service_order", "fixed_io_service_demand"})
		EXPECT_NE(std::ranges::find(out.assumptions(), std::string_view(label)), out.assumptions().end());
}

}  // namespace
}  // namespace etrace::causality
