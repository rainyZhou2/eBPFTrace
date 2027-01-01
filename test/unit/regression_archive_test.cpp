#include "recorder_fixture.h"

#include <set>

#include "causality/manifest.h"
#include "causality/solver_policy.h"
#include "causality/v1/shadow.pb.h"
#include "platform/digest.h"
#include "recorder/redact.h"
#include "recorder/regression.h"
#include "recorder/validate.h"
#include "toolkit/analyze.h"

namespace etrace::recorder::test {
namespace {
namespace fv = causality::v1;
TEST_F(RecorderFixture, FollowupIsAnUnverifiedObservationAndCannotGrantCapabilities) {
	auto read = [&](const std::string& name, const std::vector<std::string>& kinds) {
		ArchiveWriter writer(dir / name, meta);
		for (const auto& kind : kinds) {
			pb::PlanJournal row;
			row.set_plan_id("decision-" + kind);
			row.set_event_kind(kind);
			writer.append(pb::PLAN_JOURNAL, row.SerializeAsString(), row.plan_id(), "followup");
		}
		writer.finish();
		return toolkit::analyze(ArchiveReader(dir / name));
	};
	auto observed = read("one.etrace", {"no_recurrence"});
	ASSERT_TRUE(observed.contains("followup"));
	EXPECT_EQ(observed.at("followup").at("state"), "no_recurrence");
	EXPECT_EQ(observed.at("followup").at("source_trust"), "unverified");
	EXPECT_EQ(observed.at("status"), "PARTIAL");
	EXPECT_TRUE(observed.at("claims").empty());
	EXPECT_FALSE(read("other.etrace", {"APPLIED"}).contains("followup"));
	EXPECT_EQ(read("ambiguous.etrace", {"no_recurrence", "recurrence_observed"}).at("followup").at("state"),
	          "recurrence_unknown");
}

class RegressionArchiveTest : public RecorderFixture {
public:
	fs::path golden = fs::path(ETRACE_SOURCE_DIR) / "test/toolkit/golden/wait.etrace";
	static std::string get(const ArchiveReader& reader, pb::FrameKind kind) {
		for (const auto& frame : reader.index().frames())
			if (frame.kind() == kind)
				return reader.read(frame.ordinal());
		throw Error("missing expected frame");
	}
	fv::WindowInput handoff() const {
		fv::WindowInput w;
		w.set_tenant(meta.tenant());
		w.set_job_id(meta.job_id());
		w.set_begin_ns(10);
		w.set_end_ns(1000);
		w.set_input_cutoff_ns(1000);
		w.set_revision(5);
		auto event = [&](std::string source, uint64_t seq, int64_t time, std::string actor) {
			fv::Event e;
			e.set_schema_version(1);
			e.set_job_id(meta.job_id());
			e.set_host_id(meta.host_id());
			e.set_provider("sync");
			e.mutable_id()->set_source_instance(source);
			e.mutable_id()->set_sequence(seq);
			auto& at = *e.mutable_stamp();
			at.set_domain("monotonic");
			at.set_raw_ns(time);
			at.set_normalized_ns(time);
			at.set_uncertainty_ns(0);
			at.set_calibration_epoch(1);
			e.mutable_actor()->set_kind("thread");
			e.mutable_actor()->set_opaque_id(actor);
			e.mutable_actor()->set_scope(meta.host_id());
			e.mutable_actor()->set_generation(1);
			e.set_point_predecessors_complete(true);
			return e;
		};
		auto release = event("handoff", 1, 50, "20:1");
		auto acquire = event("handoff", 2, 70, "20:2");
		fv::Identity lock;
		lock.set_kind("lock");
		lock.set_opaque_id("lock-A");
		lock.set_generation(3);
		lock.set_scope(meta.host_id());
		for (auto* e : {&release, &acquire}) {
			*e->add_resources() = lock;
			e->mutable_synchronization()->set_matched_operation("op-1");
			e->mutable_synchronization()->set_outcome(fv::SATISFIED);
		}
		release.mutable_synchronization()->set_action(fv::Synchronization::RELEASE);
		acquire.mutable_synchronization()->set_action(fv::Synchronization::ACQUIRE);
		auto& dependency = *acquire.add_dependencies();
		dependency.set_relation(fv::LOCK_RELEASE);
		*dependency.mutable_prerequisite() = release.id();
		*dependency.mutable_resource() = lock;
		*w.add_events() = release;
		*w.add_events() = acquire;
		*w.mutable_target() = acquire.id();
		for (uint64_t i = 1; i <= 3; ++i) {
			auto work = event(i == 1 ? "competitor" : "decoy", i == 1 ? i : i - 1, 40,
			                  i == 1 ? "20:3" : "30:4");
			if (i == 1)
				*work.add_resources() = lock;
			work.mutable_execution()->set_kind(fv::CPU_EXECUTION);
			*work.mutable_execution()->mutable_end() = work.stamp();
			work.mutable_execution()->mutable_end()->set_raw_ns(60);
			work.mutable_execution()->mutable_end()->set_normalized_ns(60);
			*w.add_events() = work;
		}
		causality::pin_solver_policy(w, {});
		causality::seal_snapshot(w, 1000);
		return w;
	}
	void save(const fs::path& file, const fv::WindowInput& w, const fv::Diagnosis* saved = nullptr) const {
		ArchiveWriter writer(file, meta);
		fv::FactBatch raw;
		raw.set_batch_id("facts");
		*raw.mutable_events() = w.events();
		writer.append(pb::FACT_BATCH, raw.SerializeAsString(), raw.batch_id());
		auto bytes = w.SerializeAsString(), id = sha256_hex(bytes);
		writer.append(pb::WINDOW_INPUT, bytes, id);
		if (saved) {
			writer.append(pb::DIAGNOSIS, saved->SerializeAsString(), id);
			pb::ReplayReceipt receipt;
			receipt.set_window_id(id);
			receipt.set_policy_digest(w.manifest().policy_digest());
			receipt.set_algorithm_build(w.solver_policy().algorithm_version() + "/" +
			                            w.solver_policy().rule_version());
			receipt.set_solve_status(saved->status());
			receipt.set_view_version("etrace.result/v1");
			receipt.set_normalized_result_digest(sha256_hex(saved->SerializeAsString()));
			writer.append(pb::REPLAY_RECEIPT, receipt.SerializeAsString(), id);
		}
		writer.finish();
	}
};

TEST_F(RegressionArchiveTest, ReductionKeepsHandoffAndResourceCompetitorAndDropsOnlyUnrelatedGroup) {
	const auto original = handoff();
	save(path, original);
	ArchiveReader input(path);
	const auto before = contents(path);
	auto destination = dir / "reduced.etrace";
	auto result = derive_regression(input, destination, {});
	ArchiveReader reduced(destination);
	EXPECT_EQ(result.archive_id, reduced.id());
	EXPECT_EQ(contents(path), before);
	EXPECT_EQ(result.lineage.parent_window_digest(), sha256_hex(original.SerializeAsString()));
	EXPECT_EQ(result.lineage.parent_archive_id(), input.id());
	EXPECT_EQ(result.lineage.parent_revision(), original.revision());
	EXPECT_EQ(result.lineage.removed_events(), 2u);
	fv::WindowInput window;
	validation::parse(window, get(reduced, pb::WINDOW_INPUT));
	EXPECT_TRUE(causality::verify_manifest(window));
	EXPECT_EQ(window.revision(), 6u);
	ASSERT_EQ(window.events_size(), 3);
	EXPECT_EQ(window.events(0).id().source_instance(), "competitor");
	fv::FactBatch facts;
	validation::parse(facts, get(reduced, pb::FACT_BATCH));
	EXPECT_EQ(facts.events_size(), 3);
	const auto diff = toolkit::rule_diff(input, reduced);
	EXPECT_EQ(diff.at("branch_switch"), false);
	EXPECT_TRUE(diff.at("downgraded_edges").empty());
	EXPECT_TRUE(diff.at("removed_edges").empty());
	EXPECT_EQ(diff.at("same_evidence_and_budget"), false);
	EXPECT_EQ(toolkit::analyze(reduced).at("status"), "PARTIAL");
	EXPECT_THROW(derive_regression(input, path, {}), Error);
	EXPECT_EQ(contents(path), before);
}

TEST_F(RegressionArchiveTest, RemovingOnlyReleaseProofDowngradesConfirmedEdgeAndCannotReappearFromRawFacts) {
	const auto original = handoff();
	const auto d = toolkit::replay(original);
	ASSERT_EQ(d.edges_size(), 1);
	ASSERT_EQ(d.edges(0).grade(), fv::SEMANTIC);
	save(path, original);
	ArchiveReader input(path);
	Derivation remove;
	remove.remove = d.edges(0).prerequisite();
	const auto destination = dir / "negative.etrace";
	auto result = derive_regression(input, destination, remove);
	EXPECT_EQ(result.lineage.removed_events(), 1u);
	ArchiveReader negative(destination);
	fv::WindowInput window;
	validation::parse(window, get(negative, pb::WINDOW_INPUT));
	ASSERT_TRUE(causality::verify_manifest(window));
	auto replayed = toolkit::replay(window);
	ASSERT_EQ(replayed.edges_size(), 1);
	EXPECT_EQ(replayed.edges(0).grade(), fv::UNKNOWN_EVIDENCE);
	EXPECT_EQ(replayed.edges(0).reason(), "missing_prerequisite");
	EXPECT_EQ(replayed.status(), "PARTIAL");
	fv::FactBatch facts;
	validation::parse(facts, get(negative, pb::FACT_BATCH));
	for (const auto& e : facts.events())
		EXPECT_NE(e.id().SerializeAsString(), remove.remove->SerializeAsString());
	auto diff = toolkit::rule_diff(input, negative);
	ASSERT_EQ(diff.at("downgraded_edges").size(), 1);
	EXPECT_EQ(diff.at("downgraded_edges").at(0).at("before").at("grade"), "SEMANTIC");
	EXPECT_EQ(diff.at("downgraded_edges").at(0).at("after").at("grade"), "UNKNOWN_EVIDENCE");
	EXPECT_EQ(diff.at("branch_switch"), true);
	EXPECT_TRUE(diff.at("metrics").at("thread_blocked_ns").at("difference_ns").is_null());
	EXPECT_EQ(toolkit::rule_diff(negative, input).at("upgraded_edges").size(), 1);
	remove.remove = original.target();
	EXPECT_THROW(derive_regression(input, dir / "invalid", remove), InvalidArchive);
	remove.remove = original.events(0).id();
	EXPECT_THROW(derive_regression(input, dir / "invalid", remove), InvalidArchive);
	EXPECT_FALSE(fs::exists(dir / "invalid"));
}

TEST_F(RegressionArchiveTest, ReanalysisBindsParentAndComparesExplicitOldResultWithoutExecutingOldRules) {
	auto original = handoff();
	auto old = toolkit::replay(original);
	original.mutable_solver_policy()->set_rule_version("retired-rule-version");
	causality::seal_snapshot(original, 1000);
	ASSERT_EQ(old.edges_size(), 1);
	old.mutable_edges(0)->set_relation(fv::SCHED_WAKE);
	old.set_thread_blocked_ns(0);
	save(path, original, &old);
	ArchiveReader input(path);
	auto destination = dir / "new.etrace";
	EXPECT_THROW(derive_regression(input, destination, {}), toolkit::Unsupported);
	Derivation change;
	change.rules = causality::kExecutionRules;
	EXPECT_THROW(derive_regression(input, destination, change), InvalidArchive);
	change.reason = "validate lock binding";
	auto result = derive_regression(input, destination, change);
	ArchiveReader updated(destination);
	pb::ReplayReceipt receipt;
	validation::parse(receipt, get(updated, pb::REPLAY_RECEIPT));
	EXPECT_EQ(receipt.derivation().SerializeAsString(), result.lineage.SerializeAsString());
	EXPECT_EQ(receipt.derivation().parent_rules(), "retired-rule-version");
	EXPECT_EQ(receipt.derivation().reason(), change.reason);
	auto diff = toolkit::rule_diff(input, updated);
	EXPECT_EQ(diff.at("same_evidence_and_budget"), true);
	EXPECT_EQ(diff.at("before").at("source"), "unverified_saved_diagnosis");
	ASSERT_EQ(diff.at("added_edges").size(), 1);
	EXPECT_EQ(diff.at("added_edges").at(0).at("relation"), "LOCK_RELEASE");
	ASSERT_EQ(diff.at("removed_edges").size(), 1);
	EXPECT_EQ(diff.at("removed_edges").at(0).at("relation"), "SCHED_WAKE");
	EXPECT_EQ(diff.at("metrics").at("thread_blocked_ns").at("before"), "0");
	EXPECT_TRUE(diff.at("metrics").at("thread_blocked_ns").at("after").is_null());
	EXPECT_THROW(toolkit::rule_diff(updated, input), toolkit::Unsupported);
}

TEST_F(RegressionArchiveTest, ReductionHonorsCancellationAndNeverResealsInvalidParent) {
	auto original = handoff();
	original.mutable_events(0)->mutable_stamp()->set_raw_ns(50);
	save(path, original);
	ArchiveReader input(path);
	auto destination = dir / "new.etrace";
	causality::SolveBudget budget;
	std::stop_source stop;
	stop.request_stop();
	budget.stop = stop.get_token();
	EXPECT_THROW(derive_regression(input, destination, {}, budget), toolkit::Cancelled);
	EXPECT_THROW(derive_regression(input, destination, {}), InvalidArchive);
	EXPECT_FALSE(fs::exists(destination));
}

TEST_F(RegressionArchiveTest, OfflineV4ReplayCannotReinterpretCollectivesOrBypassReaderLimits) {
	auto w = handoff();
	w.mutable_solver_policy()->set_algorithm_version("graph-v4");
	causality::seal_snapshot(w, 1000);
	const auto sealed = w.SerializeAsString();
	EXPECT_NO_THROW(toolkit::replay(w));
	EXPECT_EQ(w.SerializeAsString(), sealed);
	causality::SolveBudget reader;
	EXPECT_FALSE(causality::restore_solver_policy(w, reader));
	reader.max_events = 1;
	EXPECT_THROW(toolkit::replay(w, {reader}), toolkit::Unsupported);
	for (bool sequence : {false, true}) {
		auto context = w;
		auto* event = sequence ? context.add_sequence_context() : context.add_lifecycle_context();
		event->mutable_collective()->set_phase(fv::DEVICE_COMPLETE);
		causality::seal_snapshot(context, 1000);
		EXPECT_THROW(toolkit::replay(context), toolkit::Unsupported);
	}
	auto checkpoint = w;
	checkpoint.mutable_events(0)->mutable_workload_phase()->set_phase("CHECKPOINT_WAIT");
	checkpoint.mutable_events(0)->add_resources()->set_kind("cuda_external");
	causality::seal_snapshot(checkpoint, 1000);
	EXPECT_THROW(toolkit::replay(checkpoint), toolkit::Unsupported);
	auto explicit_order = w;
	auto* dep = explicit_order.mutable_events(0)->add_dependencies();
	dep->set_relation(fv::EXECUTION_ORDER);
	dep->mutable_resource()->set_kind("cuda_external");
	causality::seal_snapshot(explicit_order, 1000);
	EXPECT_THROW(toolkit::replay(explicit_order), toolkit::Unsupported);
	w.mutable_events(0)->mutable_collective()->set_phase(fv::DEVICE_COMPLETE);
	EXPECT_THROW(toolkit::replay(w), toolkit::InvalidInput);
	causality::seal_snapshot(w, 1000);
	EXPECT_THROW(toolkit::replay(w), toolkit::Unsupported);
}

TEST_F(RegressionArchiveTest, PreservesWindowAndBindsOptionalReceiptToRawEvidence) {
	ArchiveReader input(golden);
	const auto digest = regression(input, path);
	ArchiveReader reader(path);
	EXPECT_EQ(digest, reader.id());
	EXPECT_NE(reader.id(), input.id());
	ASSERT_EQ(reader.metadata().parent_digests_size(), 1);
	EXPECT_EQ(reader.metadata().parent_digests(0), input.id());
	EXPECT_EQ(get(reader, pb::WINDOW_INPUT), get(input, pb::WINDOW_INPUT));
	for (const auto& entry : reader.index().frames())
		if (entry.kind() == pb::REPLAY_RECEIPT || entry.kind() == pb::EXPLANATION_INDEX) {
			EXPECT_FALSE(entry.required());
		}
	pb::ReplayReceipt receipt;
	pb::ExplanationIndex index;
	validation::parse(receipt, get(reader, pb::REPLAY_RECEIPT));
	validation::parse(index, get(reader, pb::EXPLANATION_INDEX));
	fv::WindowInput original;
	validation::parse(original, get(input, pb::WINDOW_INPUT));
	EXPECT_EQ(receipt.algorithm_build(), original.solver_policy().algorithm_version() + "/" +
	                                             original.solver_policy().rule_version());
	EXPECT_EQ(receipt.window_id(), index.window_id());
	EXPECT_EQ(receipt.policy_digest().size(), 64u);
	EXPECT_EQ(receipt.normalized_result_digest().size(), 64u);
	EXPECT_EQ(receipt.claimed_scope(), "unverified_input");
	ASSERT_GE(index.references_size(), 2);
	std::set<int> kinds;
	for (const auto& ref : index.references()) {
		const auto& target = reader.index().frames(static_cast<int>(ref.frame_ordinal() - 1));
		EXPECT_EQ(ref.frame_offset(), target.offset());
		EXPECT_EQ(ref.batch_id(), target.batch_or_object_id());
		kinds.insert(target.kind());
	}
	EXPECT_EQ(kinds, (std::set<int>{pb::BATCH, pb::FACT_BATCH}));
	const auto second = dir / "again.etrace";
	regression(reader, second);
	EXPECT_EQ(get(reader, pb::REPLAY_RECEIPT), get(ArchiveReader(second), pb::REPLAY_RECEIPT));
	EXPECT_EQ(toolkit::analyze(input).at("windows"), toolkit::analyze(reader).at("windows"));
}

TEST_F(RegressionArchiveTest, ConflictingRawReferencesAndMissingScopeAreNotSilentlyAccepted) {
	ArchiveReader input(golden);
	auto identity = input.metadata();
	identity.clear_archive_uuid();
	ArchiveWriter writer(dir / "conflict", identity);
	for (const auto& entry : input.index().frames()) {
		if (entry.kind() == pb::CAPTURE_METADATA)
			continue;
		auto body = input.read(entry.ordinal());
		if (entry.kind() == pb::FACT_BATCH) {
			causality::v1::FactBatch facts;
			validation::parse(facts, body);
			facts.mutable_events(0)->set_policy_epoch(7);
			body = facts.SerializeAsString();
		}
		writer.append(entry, body);
	}
	writer.finish();
	EXPECT_THROW(regression(ArchiveReader(dir / "conflict"), path), InvalidArchive);
	EXPECT_FALSE(fs::exists(path));
	const auto profile = dir / "profile";
	ArchiveWriter without_window(profile, identity);
	without_window.append(pb::BATCH, get(input, pb::BATCH), "batch-1");
	without_window.finish();
	EXPECT_THROW(regression(ArchiveReader(profile), path), InvalidArchive);
}

TEST_F(RegressionArchiveTest, RedactedDerivedResultPreservesTimingButCannotClaimOriginalProvenance) {
	redact(ArchiveReader(golden), path);
	ArchiveReader reader(path);
	toolkit::Request request;
	request.derive = true;
	const auto result = toolkit::analyze(reader, request);
	EXPECT_EQ(result.at("status"), "PARTIAL");
	EXPECT_EQ(result.at("source_trust"), "unverified");
	EXPECT_EQ(result.at("observations").at(0).at("duration_ns"), "84000000");
	EXPECT_EQ(result.at("observations").at(0).at("original_wait").at("duration_ns"), "84000000");
	EXPECT_EQ(contents(path).find("read_block"), std::string::npos);
	EXPECT_EQ(contents(path).find("node-a"), std::string::npos);
	EXPECT_EQ(contents(path).find("42:43"), std::string::npos);
	EXPECT_EQ(contents(path).find("train-42.1"), std::string::npos);
}
}  // namespace
}  // namespace etrace::recorder::test
