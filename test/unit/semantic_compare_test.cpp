#include <gtest/gtest.h>

#include "toolkit/semantic_compare.h"

namespace etrace::toolkit {
namespace {
namespace v1 = causality::v1;

v1::Diagnosis make_baseline_diagnosis() {
	v1::Diagnosis d;
	d.set_status("PARTIAL");
	d.set_tenant("tenant-a");
	d.set_job_id("train-42");
	d.set_graph_revision(3);
	d.mutable_target()->set_source_instance("rank-0");
	d.mutable_target()->set_sequence(10);
	d.set_thread_blocked_ns(84000000ULL);

	auto* e1 = d.add_edges();
	e1->mutable_prerequisite()->set_source_instance("rank-1");
	e1->mutable_prerequisite()->set_sequence(5);
	e1->mutable_dependent()->set_source_instance("rank-0");
	e1->mutable_dependent()->set_sequence(10);
	e1->set_relation(v1::RELATION_UNSPECIFIED);
	e1->set_grade(v1::OBSERVED);
	e1->set_rule("R-LOCK-01");
	auto* ref = e1->add_evidence_refs();
	ref->set_source_instance("linux");
	ref->set_sequence(99);

	d.mutable_critical_path()->mutable_duration()->set_lower_ns(84000000ULL);
	d.mutable_critical_path()->mutable_duration()->set_upper_ns(90000000ULL);
	auto* b1 = d.mutable_critical_path()->add_branches();
	auto* n1 = b1->add_nodes();
	n1->set_source_instance("rank-1");
	n1->set_sequence(5);
	auto* b2 = d.mutable_critical_path()->add_branches();
	auto* n2 = b2->add_nodes();
	n2->set_source_instance("rank-2");
	n2->set_sequence(6);

	auto* claim = d.add_claims();
	claim->set_claim_id("c-1");
	claim->set_level("L1");
	return d;
}

TEST(SemanticCompare, AcceptsReorderedUnorderedCollectionsAndDetectsNullToZeroOrGradeInflation) {
	const auto base = make_baseline_diagnosis();
	auto reordered = base;
	reordered.mutable_critical_path()->clear_branches();
	*reordered.mutable_critical_path()->add_branches() = base.critical_path().branches(1);
	*reordered.mutable_critical_path()->add_branches() = base.critical_path().branches(0);

	const auto ok = compare_diagnosis_semantics(base, reordered);
	EXPECT_TRUE(ok.equivalent) << ok.summary;

	auto null_to_zero = base;
	null_to_zero.set_peer_gpu_impact_ns(0);
	const auto bad_zero = compare_diagnosis_semantics(base, null_to_zero);
	EXPECT_FALSE(bad_zero.equivalent);
	EXPECT_TRUE(bad_zero.release_blocking);
	EXPECT_EQ(bad_zero.layer, SemanticLayer::metrics);

	auto inflated = base;
	inflated.mutable_edges(0)->set_grade(v1::SEMANTIC);
	const auto bad_grade = compare_diagnosis_semantics(base, inflated);
	EXPECT_FALSE(bad_grade.equivalent);
	EXPECT_TRUE(bad_grade.release_blocking);
	EXPECT_EQ(bad_grade.layer, SemanticLayer::judgment);

	auto dropped_branch = base;
	dropped_branch.mutable_critical_path()->mutable_branches()->RemoveLast();
	const auto bad_path = compare_diagnosis_semantics(base, dropped_branch);
	EXPECT_FALSE(bad_path.equivalent);
	EXPECT_EQ(bad_path.layer, SemanticLayer::path);
}

TEST(SemanticCompare, EnforcesRestrictedVisibilityNeverExpandsEvidenceOrClaimLevel) {
	const auto full = make_baseline_diagnosis();
	auto restricted = full;
	restricted.mutable_claims(0)->set_level("L0");
	EXPECT_TRUE(verify_restricted_projection(full, restricted).equivalent);

	auto escalated = full;
	escalated.mutable_claims(0)->set_level("L2");
	const auto bad = verify_restricted_projection(full, escalated);
	EXPECT_FALSE(bad.equivalent);
	EXPECT_TRUE(bad.release_blocking);
}

}  // namespace
}  // namespace etrace::toolkit
