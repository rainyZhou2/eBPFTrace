#include "recorder_fixture.h"

#include <set>

#include "causality/v1/shadow.pb.h"
#include "platform/digest.h"
#include "recorder/redact.h"
#include "recorder/regression.h"
#include "recorder/validate.h"
#include "toolkit/analyze.h"

namespace etrace::recorder::test {
namespace {
class RegressionArchiveTest : public RecorderFixture {
public:
	fs::path golden = fs::path(ETRACE_SOURCE_DIR) / "test/toolkit/golden/wait.etrace";
	static std::string get(const ArchiveReader& reader, pb::FrameKind kind) {
		for (const auto& frame : reader.index().frames())
			if (frame.kind() == kind)
				return reader.read(frame.ordinal());
		throw Error("missing expected frame");
	}
};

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
