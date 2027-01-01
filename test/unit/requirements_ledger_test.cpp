#include <gtest/gtest.h>

#include <cstdint>
#include <map>
#include <string>
#include <vector>

#include "core/causality/epoch_ledger.h"
#include "core/causality/requirements.h"
#include "report/result.h"

namespace etrace::causality {
namespace {

TEST(RequirementsCompiler, CompilesMinimalRoleSetsAndFallbacksForEveryClaim) {
	const auto wait_req = compile_requirements(DiagnosisClaim::thread_wait_split);
	ASSERT_FALSE(wait_req.alternatives.empty());
	EXPECT_EQ(wait_req.fallback_scope, "offcpu_total_only");

	const auto lock_req = compile_requirements(DiagnosisClaim::lock_holder_handoff);
	ASSERT_FALSE(lock_req.alternatives.empty());
	EXPECT_EQ(lock_req.fallback_scope, "waker_candidate_only");

	const auto gpu_req = compile_requirements(DiagnosisClaim::gpu_exposed_stall);
	ASSERT_FALSE(gpu_req.alternatives.empty());
	EXPECT_EQ(gpu_req.fallback_scope, "host_wait_only");

	const auto benefit_req = compile_requirements(DiagnosisClaim::recoverable_benefit);
	ASSERT_FALSE(benefit_req.alternatives.empty());
	EXPECT_EQ(benefit_req.fallback_scope, "uncalibrated_no_benefit");
}

TEST(RequirementsCoverage, EnforcesRoleIdentitySpansGapsAndUnsampledObligation) {
	const std::map<std::string, std::string> expected{
	        {"wait", "host-a@3"},
	        {"release", "host-a@3"},
	};
	const RoleProofReceipt wait_ok{
	        .role = "wait",
	        .source_key = "host-a@3",
	        .spans = {{0, 5}, {5, 10}},
	        .gaps = {},
	        .closed = true,
	        .sampled = false,
	        .unlocated_loss = false,
	};
	auto make_release = [](std::vector<CoverageInterval> gaps = {}, bool closed = true, bool sampled = false,
	                       bool unlocated_loss = false, std::string key = "host-a@3") {
		return RoleProofReceipt{
		        .role = "release",
		        .source_key = std::move(key),
		        .spans = {{0, 10}},
		        .gaps = std::move(gaps),
		        .closed = closed,
		        .sampled = sampled,
		        .unlocated_loss = unlocated_loss,
		};
	};

	const auto covered = verify_role_receipts(expected, std::vector{wait_ok, make_release({{10, 11}})}, {0, 10});
	EXPECT_EQ(covered.verdict, CoverageVerdict::covered);

	const auto internal_gap =
	        verify_role_receipts(expected, std::vector{wait_ok, make_release({{9, 10}})}, {0, 10});
	EXPECT_EQ(internal_gap.verdict, CoverageVerdict::partial);

	const auto sampled_stream =
	        verify_role_receipts(expected, std::vector{wait_ok, make_release({}, true, true, false)}, {0, 10});
	EXPECT_EQ(sampled_stream.verdict, CoverageVerdict::partial);

	const auto unlocated =
	        verify_role_receipts(expected, std::vector{wait_ok, make_release({}, true, false, true)}, {0, 10});
	EXPECT_EQ(unlocated.verdict, CoverageVerdict::partial);

	const auto open_stream =
	        verify_role_receipts(expected, std::vector{wait_ok, make_release({}, false, false, false)}, {0, 10});
	EXPECT_EQ(open_stream.verdict, CoverageVerdict::partial);

	const auto missing_role = verify_role_receipts(expected, std::vector{wait_ok}, {0, 10});
	EXPECT_EQ(missing_role.verdict, CoverageVerdict::partial);
	ASSERT_EQ(missing_role.missing_roles.size(), 1U);
	EXPECT_EQ(missing_role.missing_roles[0], "release");

	const auto duplicate_role = verify_role_receipts(expected, std::vector{wait_ok, wait_ok}, {0, 10});
	EXPECT_EQ(duplicate_role.verdict, CoverageVerdict::invalid);

	const auto wrong_generation = verify_role_receipts(
	        expected, std::vector{wait_ok, make_release({}, true, false, false, "host-a@4")}, {0, 10});
	EXPECT_EQ(wrong_generation.verdict, CoverageVerdict::invalid);

	const RoleProofReceipt broken_span{
	        .role = "wait",
	        .source_key = "host-a@3",
	        .spans = {{0, 4}, {5, 10}},
	};
	EXPECT_EQ(verify_role_receipts(expected, std::vector{broken_span, make_release()}, {0, 10}).verdict,
	          CoverageVerdict::partial);
}

TEST(RequirementsCoverage, EvaluatesCompiledClaimAndSelectsAlternativeProofSet) {
	const auto req = compile_requirements(DiagnosisClaim::lock_holder_handoff);
	std::map<std::string, std::string> keys;
	std::vector<RoleProofReceipt> receipts;
	for (const auto& role : req.alternatives.front().required_roles) {
		keys.emplace(role, "node0@epoch1");
		receipts.push_back(RoleProofReceipt{
		        .role = role,
		        .source_key = "node0@epoch1",
		        .spans = {{100, 500}},
		});
	}
	const auto full = verify_coverage(req, keys, receipts, {100, 500});
	EXPECT_EQ(full.verdict, CoverageVerdict::covered);

	receipts.pop_back();
	const auto degraded = verify_coverage(req, keys, receipts, {100, 500});
	EXPECT_EQ(degraded.verdict, CoverageVerdict::partial);
	EXPECT_EQ(degraded.permitted_fallback, "waker_candidate_only");
}

TEST(EpochLedger, ValidatesDisjointWaitDetailAndSinkEquations) {
	WaitAccounting waits{
	        .eligible_starts = 100,
	        .opened = 98,
	        .start_failed = 2,
	        .open_at_begin = 5,
	        .completed = 90,
	        .cancelled = 4,
	        .state_lost = 1,
	        .open_at_end = 8,
	};
	DetailAccounting details{
	        .candidates = 98,
	        .selected = 10,
	        .policy_skipped = 80,
	        .throttled = 7,
	        .decision_failed = 1,
	        .captured = 9,
	        .capture_failed = 1,
	        .inflight = 0,
	};
	SinkDeliveryLedger sink{
	        .accepted_ids = {1, 2, 3, 4},
	        .durable_ids = {1, 2},
	        .pending_ids = {3},
	        .failed_ids = {4},
	};
	EXPECT_TRUE(validate_accounting_equations(waits, details, &sink).ok());

	auto mismatch_waits = waits;
	mismatch_waits.completed = 91;
	EXPECT_FALSE(validate_accounting_equations(mismatch_waits, details, &sink).ok());

	auto overlapping_sink = sink;
	overlapping_sink.failed_ids.push_back(2);
	EXPECT_FALSE(validate_accounting_equations(waits, details, &overlapping_sink).ok());
}

TEST(EpochLedger, TracksOutOfOrderSequencesWithoutBitmapAndDetectsConflictsAndPreSequenceLoss) {
	BoundedSequenceTracker tracker(8);
	EXPECT_TRUE(tracker.observe(1, "d1").ok());
	EXPECT_TRUE(tracker.observe(3, "d3").ok());
	EXPECT_TRUE(tracker.observe(2, "d2").ok());
	EXPECT_TRUE(tracker.observe(2, "d2").ok());

	const auto closed_clean = tracker.finalize(3);
	EXPECT_EQ(closed_clean.status, LedgerStatus::complete);
	EXPECT_EQ(closed_clean.contiguous_watermark, 3U);
	EXPECT_TRUE(closed_clean.missing_ranges.empty());

	EXPECT_EQ(tracker.observe(2, "conflicting_payload").code, StatusCode::conflict);
	EXPECT_EQ(tracker.finalize(3).status, LedgerStatus::invalid);

	BoundedSequenceTracker large_gap(4);
	EXPECT_TRUE(large_gap.observe(1, "a").ok());
	EXPECT_TRUE(large_gap.observe(1000000000000ULL, "b").ok());
	const auto gap_audit = large_gap.finalize(1000000000000ULL);
	EXPECT_EQ(gap_audit.status, LedgerStatus::partial);
	ASSERT_EQ(gap_audit.missing_ranges.size(), 1U);
	EXPECT_EQ(gap_audit.missing_ranges[0], (SequenceRange{2, 999999999999ULL}));

	BoundedSequenceTracker pre_seq(8);
	EXPECT_TRUE(pre_seq.observe(1, "a").ok());
	pre_seq.record_pre_sequence_drop(5, {100, 200});
	const auto pre_audit = pre_seq.finalize(1);
	EXPECT_EQ(pre_audit.status, LedgerStatus::partial);
	EXPECT_EQ(pre_audit.pre_sequence_unknown, 5U);
	EXPECT_TRUE(pre_audit.missing_ranges.empty());

	BoundedSequenceTracker tail_aborted(8);
	EXPECT_TRUE(tail_aborted.observe(1, "a").ok());
	tail_aborted.record_tail_abort(3, {200, 250});
	const auto tail_audit = tail_aborted.finalize(1);
	EXPECT_EQ(tail_audit.status, LedgerStatus::partial);
	EXPECT_TRUE(tail_audit.unclosed_tail);
}

TEST(ReportClaimRequirementsAudit, ProjectsCompiledRequirementsAndVerdictsWithoutMutatingResultV1) {
	v1::WindowInput window;
	window.set_tenant("tenant-a");
	window.set_job_id("train-job");
	window.set_revision(2);
	window.set_begin_ns(100);
	window.set_end_ns(500);
	window.mutable_target()->set_source_instance("sched");
	window.mutable_target()->set_sequence(1);

	auto* wait_ev = window.add_events();
	wait_ev->set_job_id("train-job");
	wait_ev->set_host_id("node-0");
	wait_ev->set_provider("etrace-linux");
	wait_ev->set_schema_version(1);
	*wait_ev->mutable_id() = window.target();
	wait_ev->mutable_stamp()->set_domain("unix");
	wait_ev->mutable_stamp()->set_raw_ns(150);
	wait_ev->mutable_stamp()->set_normalized_ns(150);
	wait_ev->mutable_stamp()->set_calibration_epoch(1);
	*wait_ev->mutable_wait()->mutable_end() = wait_ev->stamp();
	wait_ev->mutable_wait()->mutable_end()->set_raw_ns(350);
	wait_ev->mutable_wait()->mutable_end()->set_normalized_ns(350);

	auto* coll_ev = window.add_events();
	coll_ev->set_job_id("train-job");
	coll_ev->set_host_id("node-0");
	coll_ev->set_provider("etrace-nccl");
	coll_ev->set_schema_version(1);
	coll_ev->mutable_id()->set_source_instance("nccl");
	coll_ev->mutable_id()->set_sequence(1);
	*coll_ev->mutable_stamp() = wait_ev->stamp();
	coll_ev->mutable_collective()->set_sequence_namespace("tp");
	coll_ev->mutable_collective()->mutable_operation()->set_name("allreduce");

	v1::Diagnosis partial_diag;
	partial_diag.set_job_id("train-job");
	partial_diag.set_graph_revision(2);
	partial_diag.set_status("PARTIAL");
	*partial_diag.mutable_target() = window.target();
	partial_diag.mutable_coverage()->set_sources_with_gaps(1);

	const auto audit = report::audit_claim_requirements(window, partial_diag);
	EXPECT_EQ(audit.at("schema"), "etrace.claim-requirements/v1");
	EXPECT_EQ(audit.at("job_id"), "train-job");
	EXPECT_EQ(audit.at("diagnosis_status"), "PARTIAL");
	ASSERT_TRUE(audit.at("claims").is_array());
	ASSERT_GE(audit.at("claims").size(), 2u);

	bool saw_wait = false;
	bool saw_nccl = false;
	for (const auto& row : audit.at("claims")) {
		if (row.at("claim") == "thread_wait_split") {
			saw_wait = true;
			EXPECT_EQ(row.at("fallback_scope"), "offcpu_total_only");
			EXPECT_EQ(row.at("verdict"), "PARTIAL");
		}
		if (row.at("claim") == "nccl_slow_rank") {
			saw_nccl = true;
			EXPECT_EQ(row.at("fallback_scope"), "observed_members_partial");
			EXPECT_EQ(row.at("verdict"), "PARTIAL");
		}
	}
	EXPECT_TRUE(saw_wait);
	EXPECT_TRUE(saw_nccl);

	v1::Diagnosis complete_diag = partial_diag;
	complete_diag.set_status("COMPLETE");
	complete_diag.mutable_coverage()->set_sources_with_gaps(0);
	const auto complete_audit = report::audit_claim_requirements(window, complete_diag);
	EXPECT_EQ(complete_audit.at("claims").front().at("verdict"), "COVERED");

	const auto projected = report::project(window, partial_diag, window.SerializeAsString(), false);
	EXPECT_FALSE(projected.contains("claim_requirements"));
}

}  // namespace
}  // namespace etrace::causality
