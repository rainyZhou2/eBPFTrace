#include <gtest/gtest.h>

#include <cstdint>
#include <limits>
#include <string>
#include <vector>

#include "analysis/measurement.h"
#include "causality/engine.h"
#include "causality/explanation.h"

namespace etrace::causality {
namespace {

constexpr int64_t kMs = 1'000'000LL;

void set_monotonic_stamp(v1::ClockStamp* stamp, uint64_t ns) {
	stamp->set_domain("monotonic");
	stamp->set_raw_ns(ns);
	stamp->set_normalized_ns(static_cast<int64_t>(ns));
	stamp->set_uncertainty_ns(0);
	stamp->set_calibration_epoch(1);
}

v1::Identity make_resource(const std::string& kind, const std::string& opaque, const std::string& scope = "host-a",
                           uint64_t generation = 1) {
	v1::Identity id;
	id.set_kind(kind);
	id.set_opaque_id(opaque);
	id.set_scope(scope);
	id.set_generation(generation);
	return id;
}

v1::Event& add_event(v1::WindowInput& input, const std::string& source, uint64_t seq, uint64_t time_ns,
                     const std::string& host = "host-a") {
	auto& e = *input.add_events();
	e.mutable_id()->set_source_instance(source);
	e.mutable_id()->set_sequence(seq);
	e.set_schema_version(1);
	e.set_host_id(host);
	e.set_job_id(input.job_id());
	e.set_provider("etrace-linux");
	set_monotonic_stamp(e.mutable_stamp(), time_ns);
	return e;
}

v1::WindowInput make_lock_handoff_window() {
	v1::WindowInput input;
	input.set_tenant("tenant-a");
	input.set_job_id("job-lock-1");
	input.set_begin_ns(0);
	input.set_end_ns(100 * kMs);
	input.set_revision(3);
	input.mutable_solver_policy()->set_rule_version("exec-v2");

	const auto lock = make_resource("lock", "mutex-0x4000", "host-a", 1);

	auto& release = add_event(input, "pthread_lock", 1, 12 * kMs);
	*release.mutable_actor() = make_resource("thread", "owner-tid-10", "host-a", 1);
	*release.add_resources() = lock;
	auto* rel_sync = release.mutable_synchronization();
	rel_sync->set_action(v1::Synchronization::RELEASE);
	rel_sync->set_outcome(v1::SATISFIED);
	rel_sync->set_matched_operation("handoff-7");

	auto& acquire = add_event(input, "pthread_lock", 2, 15 * kMs);
	*acquire.mutable_actor() = make_resource("thread", "waiter-tid-11", "host-a", 1);
	*acquire.add_resources() = lock;
	auto* acq_sync = acquire.mutable_synchronization();
	acq_sync->set_action(v1::Synchronization::ACQUIRE);
	acq_sync->set_outcome(v1::SATISFIED);
	acq_sync->set_matched_operation("handoff-7");

	*input.mutable_target() = acquire.id();
	return input;
}

TEST(EdgeExplanations, PreservesParallelEdgesAndMarksDisputedOrMissingProof) {
	auto window = make_lock_handoff_window();
	auto diag = solve(window);

	ASSERT_GE(diag.edges_size(), 1);
	const auto base_edge = diag.edges(0);

	auto* parallel = diag.add_edges();
	*parallel->mutable_prerequisite() = base_edge.prerequisite();
	*parallel->mutable_dependent() = base_edge.dependent();
	parallel->set_relation(v1::SCHED_WAKE);
	parallel->set_grade(v1::SEMANTIC);
	parallel->set_rule("sched_wake/v2");
	*parallel->add_evidence_refs() = base_edge.prerequisite();

	const auto report = explain_edges(window, diag);
	EXPECT_FALSE(report.truncated);
	ASSERT_EQ(report.explanations.size(), 2U);
	EXPECT_NE(report.explanations[0].claim_id, report.explanations[1].claim_id);
	EXPECT_EQ(report.explanations[0].decision, "dependency");
	EXPECT_EQ(report.explanations[1].decision, "dependency");
	EXPECT_EQ(report.explanations[1].rule_id, "sched_wake");
	EXPECT_EQ(report.explanations[1].rule_version, "v2");

	auto* missing_ref_edge = diag.add_edges();
	*missing_ref_edge = *parallel;
	missing_ref_edge->set_relation(v1::THREAD_ORDER);
	auto* ghost = missing_ref_edge->add_evidence_refs();
	ghost->set_source_instance("missing-source");
	ghost->set_sequence(99);

	const auto missing_report = explain_edges(window, diag);
	ASSERT_EQ(missing_report.explanations.size(), 3U);
	EXPECT_EQ(missing_report.explanations[2].decision, "candidate");
	EXPECT_NE(std::find(missing_report.explanations[2].missing.begin(),
	                    missing_report.explanations[2].missing.end(), "unresolved_edge_evidence"),
	          missing_report.explanations[2].missing.end());

	auto* conflict_edge = diag.add_edges();
	*conflict_edge->mutable_prerequisite() = base_edge.prerequisite();
	*conflict_edge->mutable_dependent() = base_edge.dependent();
	conflict_edge->set_relation(base_edge.relation());
	conflict_edge->set_grade(v1::CONFLICT);
	conflict_edge->set_rule("lock_handoff/v2");
	conflict_edge->set_reason("same_generation_conflict");

	const auto disputed_report = explain_edges(window, diag);
	EXPECT_EQ(disputed_report.explanations[0].decision, "disputed");
	EXPECT_FALSE(disputed_report.explanations[0].contradicting_refs.empty());
}

TEST(FalsifiabilityAudit, VerifiesSoleProofDeletionDecoyInvarianceConflictQuarantineAndBackupProofUpdate) {
	const auto window = make_lock_handoff_window();
	const auto original_bytes = window.SerializeAsString();

	const auto audit = audit_falsifiability(window);
	EXPECT_TRUE(audit.passed);
	EXPECT_TRUE(audit.proof_removal_verified);
	EXPECT_TRUE(audit.unrelated_decoy_invariant);
	EXPECT_TRUE(audit.conflict_quarantine_verified);
	EXPECT_TRUE(audit.failure_reasons.empty());
	EXPECT_EQ(window.SerializeAsString(), original_bytes);
	EXPECT_GT(audit.without_proof_window.revision(), window.revision());
	EXPECT_GT(audit.decoy_window.revision(), window.revision());
	EXPECT_GT(audit.conflict_window.revision(), window.revision());

	auto dual_window = make_lock_handoff_window();
	const auto alt_fence = make_resource("cuda_event_record", "ev-backup", "host-a", 1);
	auto& backup_complete = add_event(dual_window, "cuda-driver", 1, 13 * kMs);
	*backup_complete.mutable_actor() = make_resource("thread", "owner-tid-10", "host-a", 1);
	*backup_complete.add_resources() = alt_fence;
	backup_complete.mutable_synchronization()->set_action(v1::Synchronization::CUDA_EVENT_COMPLETE);
	backup_complete.mutable_synchronization()->set_outcome(v1::SATISFIED);
	backup_complete.mutable_synchronization()->set_matched_operation("ev-op-1");

	auto& gate_acquire = *dual_window.mutable_events(1);
	auto* dep1 = gate_acquire.add_dependencies();
	*dep1->mutable_prerequisite() = dual_window.events(0).id();
	*dep1->mutable_resource() = make_resource("lock", "mutex-0x4000", "host-a", 1);
	dep1->set_relation(v1::LOCK_RELEASE);

	const auto dual_audit = audit_falsifiability(dual_window);
	EXPECT_TRUE(dual_audit.passed);
}

TEST(DeviceExposureMeasurement, MissingGpuEvidenceCannotCloseFleetUpperBound) {
	DeviceExposureInput measured;
	measured.device = make_resource("gpu", "GPU-0");
	measured.requested_window = {0, 100};
	measured.verified_coverage = measured.definite_blocked = measured.possible_blocked = {{0, 100}};
	const auto known = compute_device_exposure_bounds(measured);
	auto other = measured;
	other.device = make_resource("gpu", "GPU-1");
	other.verified_coverage.clear();
	const auto unobserved = compute_device_exposure_bounds(other);
	EXPECT_FALSE(unobserved.lower_verified_ns);
	EXPECT_FALSE(unobserved.upper_verified_ns);
	other.verified_coverage = {{0, 100}};
	other.definite_blocked.clear();
	other.possible_blocked.clear();
	const auto aggregate = aggregate_physical_gpu_exposure({known, compute_device_exposure_bounds(other)});
	EXPECT_TRUE(aggregate.valid);
	EXPECT_EQ(aggregate.lower_ns, 100U);
	EXPECT_FALSE(aggregate.upper_ns);
	EXPECT_FALSE(aggregate.upper_gpu_seconds);

	auto alias = known;
	alias.physical_device = other.device;
	EXPECT_FALSE(aggregate_physical_gpu_exposure({known, alias}).valid);
	auto inverted = known;
	inverted.upper_verified_ns = 99u;
	EXPECT_FALSE(aggregate_physical_gpu_exposure({inverted}).valid);
}

TEST(DeviceExposureMeasurement, ContradictorySlicesCannotEstablishExposureEvenWithPlausibleTotals) {
	DeviceExposureInput input;
	input.device = make_resource("gpu", "GPU-0");
	input.requested_window = {0, 100};
	input.verified_coverage = {{0, 100}};
	input.definite_blocked = {{0, 20}};
	input.possible_blocked = {{20, 100}};
	const auto disjoint = compute_device_exposure_bounds(input);
	EXPECT_FALSE(disjoint.lower_verified_ns);
	EXPECT_FALSE(disjoint.upper_verified_ns);
	input.possible_blocked = {{40, 100}, {0, 40}};
	input.definite_work = {{10, 20}};
	input.possible_work = {{30, 40}};
	const auto mismatch = compute_device_exposure_bounds(input);
	EXPECT_FALSE(mismatch.lower_verified_ns);
	EXPECT_FALSE(mismatch.upper_verified_ns);
	input.possible_work.push_back({10, 20});
	const auto valid = compute_device_exposure_bounds(input);
	EXPECT_EQ(valid.lower_verified_ns, 10U);
	EXPECT_EQ(valid.upper_verified_ns, 90U);
}

TEST(DeviceExposureMeasurement, GapExpansionAcrossTheSignedClockRangeIsSaturating) {
	DeviceExposureInput input;
	constexpr auto first = std::numeric_limits<int64_t>::min();
	constexpr auto last = std::numeric_limits<int64_t>::max();
	input.device = make_resource("gpu", "GPU-0");
	input.requested_window = {first, last};
	input.verified_coverage = input.definite_blocked = input.possible_blocked = {{first, last}};
	input.unverified_gaps = {{1, 2}};
	input.gap_uncertainty_ns = 2;
	const auto partial = compute_device_exposure_bounds(input);
	EXPECT_EQ(partial.lower_verified_ns, std::numeric_limits<uint64_t>::max() - 5);
	ASSERT_EQ(partial.unknown_slices.size(), 1u);
	EXPECT_EQ(partial.unknown_slices[0].begin_ns, -1);
	EXPECT_EQ(partial.unknown_slices[0].end_ns, 4);
	input.gap_uncertainty_ns = std::numeric_limits<uint64_t>::max();
	const auto absent = compute_device_exposure_bounds(input);
	EXPECT_FALSE(absent.lower_verified_ns);
	ASSERT_EQ(absent.unknown_slices.size(), 1u);
	EXPECT_EQ(absent.unknown_slices[0], input.requested_window);
}

TEST(DeviceExposureMeasurement, MatchesHandCalculatedVectorCoverageHoleAndNullSemantics) {
	DeviceExposureInput card0;
	card0.device = make_resource("gpu", "GPU-0000", "node-0", 1);
	card0.physical_device = card0.device;
	card0.requested_window = {0, 100 * kMs};
	card0.definite_blocked = {{20 * kMs, 80 * kMs}};
	card0.possible_blocked = {{18 * kMs, 82 * kMs}};
	card0.definite_work = {{25 * kMs, 35 * kMs}, {50 * kMs, 60 * kMs}};
	card0.possible_work = {{24 * kMs, 36 * kMs}, {49 * kMs, 61 * kMs}};
	card0.verified_coverage = {{0, 50 * kMs}, {50 * kMs, 100 * kMs}};
	card0.blocker_sources = {"nccl-rank-1", "nccl-rank-1", "storage-ckpt"};

	const auto closed0 = compute_device_exposure_bounds(card0);
	ASSERT_TRUE(closed0.lower_verified_ns.has_value());
	ASSERT_TRUE(closed0.upper_verified_ns.has_value());
	EXPECT_EQ(*closed0.lower_verified_ns, 36ULL * kMs);
	EXPECT_EQ(*closed0.upper_verified_ns, 44ULL * kMs);
	EXPECT_TRUE(closed0.unknown_slices.empty());
	ASSERT_EQ(closed0.blocker_sources.size(), 2U);

	auto card0_hole = card0;
	card0_hole.unverified_gaps = {{40 * kMs, 50 * kMs}};
	card0_hole.gap_uncertainty_ns = 1ULL * kMs;
	const auto partial0 = compute_device_exposure_bounds(card0_hole);
	ASSERT_TRUE(partial0.lower_verified_ns.has_value());
	EXPECT_EQ(*partial0.lower_verified_ns, 26ULL * kMs);
	EXPECT_FALSE(partial0.upper_verified_ns.has_value());
	EXPECT_FALSE(partial0.unknown_slices.empty());

	DeviceExposureInput card1;
	card1.device = make_resource("gpu", "GPU-0001", "node-0", 1);
	card1.physical_device = card1.device;
	card1.requested_window = {0, 100 * kMs};
	card1.definite_blocked = {{10 * kMs, 30 * kMs}};
	card1.possible_blocked = {{10 * kMs, 30 * kMs}};
	card1.verified_coverage = {{0, 100 * kMs}};
	const auto closed1 = compute_device_exposure_bounds(card1);
	ASSERT_TRUE(closed1.lower_verified_ns.has_value());
	ASSERT_TRUE(closed1.upper_verified_ns.has_value());
	EXPECT_EQ(*closed1.lower_verified_ns, 20ULL * kMs);
	EXPECT_EQ(*closed1.upper_verified_ns, 20ULL * kMs);

	const auto fleet = aggregate_physical_gpu_exposure({closed0, closed1});
	EXPECT_TRUE(fleet.valid);
	ASSERT_TRUE(fleet.lower_ns.has_value());
	ASSERT_TRUE(fleet.upper_ns.has_value());
	EXPECT_EQ(*fleet.lower_ns, 56ULL * kMs);
	EXPECT_EQ(*fleet.upper_ns, 64ULL * kMs);
	ASSERT_TRUE(fleet.lower_gpu_seconds.has_value());
	ASSERT_TRUE(fleet.upper_gpu_seconds.has_value());
	EXPECT_NEAR(*fleet.lower_gpu_seconds, 0.056, 1e-9);
	EXPECT_NEAR(*fleet.upper_gpu_seconds, 0.064, 1e-9);

	const auto partial_fleet = aggregate_physical_gpu_exposure({partial0, closed1});
	EXPECT_TRUE(partial_fleet.valid);
	ASSERT_TRUE(partial_fleet.lower_ns.has_value());
	EXPECT_EQ(*partial_fleet.lower_ns, 46ULL * kMs);
	EXPECT_FALSE(partial_fleet.upper_ns.has_value());

	auto mig_device = closed1;
	mig_device.device = make_resource("gpu_partition", "MIG-1g.10gb-0", "node-0", 1);
	const auto mixed = aggregate_physical_gpu_exposure({closed0, mig_device});
	EXPECT_FALSE(mixed.valid);
	EXPECT_EQ(mixed.rejection_reason, "mixed_physical_and_partition_scope");

	DeviceExposureInput fully_masked;
	fully_masked.device = card0.device;
	fully_masked.physical_device = card0.physical_device;
	fully_masked.requested_window = {0, 50 * kMs};
	fully_masked.definite_blocked = {{20 * kMs, 30 * kMs}};
	fully_masked.possible_blocked = {{20 * kMs, 30 * kMs}};
	fully_masked.definite_work = {{20 * kMs, 30 * kMs}};
	fully_masked.possible_work = {{20 * kMs, 30 * kMs}};
	fully_masked.verified_coverage = {{0, 50 * kMs}};
	const auto zero_exposed = compute_device_exposure_bounds(fully_masked);
	ASSERT_TRUE(zero_exposed.lower_verified_ns.has_value());
	ASSERT_TRUE(zero_exposed.upper_verified_ns.has_value());
	EXPECT_EQ(*zero_exposed.lower_verified_ns, 0ULL);
	EXPECT_EQ(*zero_exposed.upper_verified_ns, 0ULL);

	DeviceExposureInput no_blocker;
	no_blocker.device = card0.device;
	no_blocker.physical_device = card0.physical_device;
	no_blocker.requested_window = {0, 50 * kMs};
	no_blocker.verified_coverage = {{0, 50 * kMs}};
	const auto null_exposed = compute_device_exposure_bounds(no_blocker);
	EXPECT_FALSE(null_exposed.lower_verified_ns.has_value());
	EXPECT_FALSE(null_exposed.upper_verified_ns.has_value());
}

TEST(AttributableDelayAndSummary, ReproducesL2FormulaRejectsMissingControlsAndSeparatesFourMetrics) {
	L2DelayInput l2;
	l2.service_duration_ns = 50ULL * kMs;
	l2.consumer_wait_span_ns = 25ULL * kMs;
	l2.gate_competitor_margins_ns = {18ULL * kMs};
	l2.healthy_controls_ns = {10ULL * kMs, 20ULL * kMs, 30ULL * kMs, 35ULL * kMs};

	const auto verified = compute_l2_delay_bounds(l2);
	EXPECT_EQ(verified.claim_level, "L2");
	ASSERT_TRUE(verified.delay_bounds.has_value());
	EXPECT_EQ(verified.delay_bounds->lower_ns, 15ULL * kMs);
	ASSERT_TRUE(verified.delay_bounds->upper_ns.has_value());
	EXPECT_EQ(*verified.delay_bounds->upper_ns, 18ULL * kMs);

	auto no_controls = l2;
	no_controls.healthy_controls_ns.clear();
	const auto cap_only = compute_l2_delay_bounds(no_controls);
	EXPECT_EQ(cap_only.claim_level, "L1");
	EXPECT_FALSE(cap_only.delay_bounds.has_value());
	ASSERT_TRUE(cap_only.local_cap_ns.has_value());
	EXPECT_EQ(*cap_only.local_cap_ns, 18ULL * kMs);
	EXPECT_EQ(cap_only.rejection_reason, "missing_healthy_controls");

	auto tied_runner_up = l2;
	tied_runner_up.gate_competitor_margins_ns = {0ULL};
	const auto tied_res = compute_l2_delay_bounds(tied_runner_up);
	EXPECT_EQ(tied_res.claim_level, "L1");
	EXPECT_FALSE(tied_res.delay_bounds.has_value());
	EXPECT_EQ(tied_res.rejection_reason, "zero_competitor_margin");

	auto missing_consumer = l2;
	missing_consumer.consumer_wait_span_ns.reset();
	const auto missing_res = compute_l2_delay_bounds(missing_consumer);
	EXPECT_EQ(missing_res.claim_level, "L1");
	EXPECT_FALSE(missing_res.delay_bounds.has_value());
	EXPECT_EQ(missing_res.rejection_reason, "missing_consumer_wait_span");

	const auto thread_stats = compute_thread_blocked_ns({
	        {.host_id = "host-a",
	         .thread_id = "tid-1",
	         .generation = 1,
	         .clock_domain = "monotonic",
	         .calibration_epoch = 1,
	         .span = {10 * kMs, 30 * kMs}},
	        {.host_id = "host-a",
	         .thread_id = "tid-1",
	         .generation = 1,
	         .clock_domain = "monotonic",
	         .calibration_epoch = 1,
	         .span = {20 * kMs, 40 * kMs}},
	        {.host_id = "host-a",
	         .thread_id = "tid-2",
	         .generation = 1,
	         .clock_domain = "monotonic",
	         .calibration_epoch = 1,
	         .span = {15 * kMs, 35 * kMs}},
	});
	ASSERT_TRUE(thread_stats.has_value());
	EXPECT_EQ(thread_stats->thread_ns, 50ULL * kMs);
	EXPECT_EQ(thread_stats->end_to_end_union_ns, 30ULL * kMs);

	v1::Diagnosis diag;
	diag.set_status("COMPLETE");
	diag.set_thread_blocked_ns(50ULL * kMs);
	diag.set_peer_gpu_impact_ns(36ULL * kMs);
	diag.set_peer_gpu_impact_upper_ns(44ULL * kMs);
	auto* target = diag.mutable_impact_summary()->add_targets();
	target->mutable_target()->set_source_instance("step-0");
	target->mutable_target()->set_sequence(1);
	target->set_strongest_claim("L2");
	target->mutable_delay_ns()->set_lower_ns(15ULL * kMs);
	target->mutable_delay_ns()->set_upper_ns(18ULL * kMs);

	v1::Simulation unvalidated_sim;
	unvalidated_sim.set_status("model_unvalidated");
	unvalidated_sim.set_signed_delta_ns(20 * kMs);
	unvalidated_sim.add_rejection_reasons("missing_independent_holdout");

	const auto summary = summarize_measurements(diag, &unvalidated_sim);
	ASSERT_TRUE(summary.thread_blocked_ns.has_value());
	EXPECT_EQ(*summary.thread_blocked_ns, 50ULL * kMs);
	ASSERT_TRUE(summary.device_exposed_wait_ns.has_value());
	EXPECT_EQ(summary.device_exposed_wait_ns->lower_ns, 36ULL * kMs);
	ASSERT_TRUE(summary.device_exposed_wait_ns->upper_ns.has_value());
	EXPECT_EQ(*summary.device_exposed_wait_ns->upper_ns, 44ULL * kMs);
	ASSERT_EQ(summary.attributable_target_delays.size(), 1U);
	EXPECT_EQ(summary.attributable_target_delays[0].second.lower_ns, 15ULL * kMs);
	EXPECT_FALSE(summary.recoverable_benefit_ns.has_value());

	diag.set_truncated(true);
	const auto truncated_summary = summarize_measurements(diag, nullptr);
	EXPECT_TRUE(truncated_summary.attributable_target_delays.empty());
}

}  // namespace
}  // namespace etrace::causality
