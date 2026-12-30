#include "recorder_fixture.h"

#include <unistd.h>

#include "causality/v1/service.pb.h"
#include "causality/v1/shadow.pb.h"
#include "model/offcpu_evidence.h"
#include "platform/digest.h"
#include "recorder/redact.h"
#include "recorder/validate.h"
#include "wire/wire.h"

namespace etrace::recorder::test {
namespace {
class ArchiveTest : public RecorderFixture {
public:
	std::string write_profile() {
		ArchiveWriter out(path, meta);
		out.append(pb::BATCH, batch("a"), "a");
		out.metadata().set_interrupted(true);
		out.finish();
		return contents(path);
	}
	static void rejected(const std::string& raw) { EXPECT_THROW(ArchiveReader{std::span<const char>(raw)}, Error); }
};

TEST_F(ArchiveTest, PortableLittleEndianAndReadOnlyDescriptor) {
	const auto raw = write_profile();
	ASSERT_GT(raw.size(), 128u);
	EXPECT_EQ(raw.substr(0, 8), "ETRACE01");
	EXPECT_EQ(raw.substr(8, 24), std::string(1, 1) + std::string(23, '\0'));
	EXPECT_EQ(io::get(raw, 32, 2), 2u);
	EXPECT_EQ(io::get(raw, 36, 4), 64u);
	EXPECT_EQ(io::get(raw, 40, 8), 1u);
	EXPECT_EQ(io::get(raw, 48, 8), batch("a").size());
	EXPECT_EQ(raw.substr(64, 32), io::digest(batch("a")));
	auto tail = raw.substr(raw.size() - 96);
	EXPECT_EQ(tail.substr(0, 8), "ETEND001");
	EXPECT_EQ(io::get(tail, 24, 8), raw.size());
	EXPECT_EQ(io::get(tail, 8, 8) + io::get(tail, 16, 8), raw.size() - 96);
	auto fd = io::open(path, O_RDONLY);
	ASSERT_EQ(::lseek(fd.get(), 7, SEEK_SET), 7);
	ArchiveReader reader(fd.get());
	EXPECT_EQ(::lseek(fd.get(), 0, SEEK_CUR), 7);
	fd = io::File{};
	EXPECT_EQ(reader.id(), sha256_hex(raw.substr(0, raw.size() - 96)));
	EXPECT_EQ(reader.read(1), batch("a"));
	EXPECT_TRUE(reader.metadata().profile_only());
	EXPECT_TRUE(reader.metadata().interrupted());
	EXPECT_EQ(reader.index().frames_size(), 2);
	EXPECT_EQ(reader.index().archive_uuid(), reader.metadata().archive_uuid());
	EXPECT_THROW(reader.read(0), InvalidArchive);
	EXPECT_THROW(reader.read(3), InvalidArchive);
	EXPECT_EQ(fs::status(path).permissions(), fs::perms::owner_read | fs::perms::owner_write);
}

TEST_F(ArchiveTest, RefusesOverwriteAndChecksEveryReadOnOriginalDescriptor) {
	const auto raw = write_profile();
	ArchiveReader reader(path);
	auto file = io::open(path, O_RDWR);
	EXPECT_THROW(ArchiveReader{file.get()}, InvalidArchive);
	EXPECT_THROW(ArchiveWriter(path, meta).finish(), Error);
	EXPECT_EQ(contents(path), raw);
	auto moved = path.string() + ".old";
	fs::rename(path, moved);
	ArchiveWriter(path, meta).finish();
	EXPECT_EQ(reader.read(1), batch("a"));
	ASSERT_EQ(::pwrite(file.get(), "?", 1, 96), 1);
	EXPECT_THROW(reader.read(1), InvalidArchive);
	fs::create_symlink(path, dir / "link");
	EXPECT_THROW(ArchiveReader{dir / "link"}, Error);
	fs::create_directory_symlink(dir, dir / "root");
	EXPECT_THROW(ArchiveReader{dir / "root/test.etrace"}, Error);
	EXPECT_THROW(ArchiveWriter(dir / "root/other", meta), Error);
}

TEST_F(ArchiveTest, RejectsTruncationAppendedBytesAndInvalidIndexBounds) {
	const auto raw = write_profile();
	for (size_t length = 0; length < raw.size(); ++length)
		rejected(raw.substr(0, length));
	for (size_t i = 0; i < raw.size(); ++i) {
		auto copy = raw;
		copy[i] ^= 1;
		rejected(copy);
	}
	auto huge = raw;
	huge.replace(huge.size() - 88, 8, 8, '\xff');
	rejected(huge);
	rejected(raw + "tail");
}

TEST_F(ArchiveTest, OuterDigestDoesNotExcuseForgedFrameHeaderOrModifiedBody) {
	auto raw = write_profile();
	for (size_t pos : {32, 34, 36, 40, 48, 56, 64, 96}) {
		auto copy = raw;
		copy[pos] ^= 1;
		copy.replace(copy.size() - 32, 32, io::digest(copy.substr(0, copy.size() - 96)));
		rejected(copy);
	}
}
TEST_F(ArchiveTest, ExplicitLimitsAndCancellationApplyToBorrowedMemory) {
	auto raw = write_profile();
	auto data = std::span<const char>(raw);
	ArchiveReader reader(data);
	EXPECT_EQ(reader.read(1), batch("a"));
	ReaderLimits limits;
	limits.archive_bytes = raw.size() - 1;
	EXPECT_THROW((ArchiveReader{data, {}, limits}), ArchiveLimit);
	limits = {};
	limits.frames = 1;
	EXPECT_THROW((ArchiveReader{data, {}, limits}), ArchiveLimit);
	limits = {};
	limits.index_bytes = 1;
	EXPECT_THROW((ArchiveReader{data, {}, limits}), ArchiveLimit);
	limits = {};
	limits.frame_bytes = 1;
	EXPECT_THROW((ArchiveReader{data, {}, limits}), ArchiveLimit);
	int calls = 0;
	EXPECT_THROW((ArchiveReader{data,
	                            [&] {
		                            if (++calls == 4)
			                            throw Error("cancelled");
	                            }}),
	             Error);
	EXPECT_EQ(calls, 4);
	raw[96] ^= 1;
	EXPECT_THROW(reader.read(1), InvalidArchive);
}

TEST_F(ArchiveTest, RecordsUnknownOptionalFramesAndRejectsRequiredExtensions) {
	pb::FrameEntry extension;
	extension.set_kind(static_cast<pb::FrameKind>(77));
	extension.set_stream_id("device");
	extension.set_generation(8);
	extension.set_batch_or_object_id("object");
	ArchiveWriter out(path, meta);
	out.append(extension, "unknown");
	out.finish();
	ArchiveReader reader(path);
	EXPECT_EQ(reader.unknown_kinds(), std::vector<uint16_t>{77});
	extension.set_required(true);
	EXPECT_THROW(ArchiveWriter(dir / "future", meta).append(extension, "unknown"), InvalidArchive);
}

TEST_F(ArchiveTest, NoPublicationOfMissingManifestsOrCrossScopeBatches) {
	causality::v1::WindowInput w;
	w.set_tenant(meta.tenant());
	w.set_job_id(meta.job_id());
	{
		ArchiveWriter writer(path, meta);
		writer.append(pb::WINDOW_INPUT, w.SerializeAsString(), "window");
		EXPECT_THROW(writer.finish(), InvalidArchive);
	}
	EXPECT_FALSE(fs::exists(path));
	meta.set_job_id("another");
	ArchiveWriter other(path, meta);
	other.append(pb::BATCH, batch("event"), "event");
	EXPECT_THROW(other.finish(), InvalidArchive);
	EXPECT_FALSE(fs::exists(path));
}

TEST_F(ArchiveTest, RejectsDuplicateKeysMalformedWireAndEventExplosion) {
	ArchiveWriter writer(path, meta);
	writer.append(pb::BATCH, batch("a"), "a");
	EXPECT_THROW(writer.append(pb::BATCH, batch("a"), "a"), InvalidArchive);
	EXPECT_THROW(writer.finish(), InvalidArchive);
	v1::Batch parsed;
	EXPECT_THROW(validation::parse(parsed, "\x12\xff"), InvalidArchive);
	v1::Batch many;
	many.add_events();
	many.add_offcpu();
	ReaderLimits limits;
	limits.events = 1;
	EXPECT_THROW(validation::parse(parsed, many.SerializeAsString(), limits), ArchiveLimit);
	EXPECT_THROW(validation::parse(parsed, batch("large", 65537)), ArchiveLimit);
}

TEST_F(ArchiveTest, RedactionDropsSecretsAndAuthorityWhileRebindingTheOriginalWait) {
	meta.set_target_pid(747);
	meta.add_gaps("sensitive-diagnosis");
	model::Batch batch;
	batch.id = "sensitive-batch";
	batch.resource.node = meta.host_id();
	batch.resource.agent_id = meta.session_id();
	batch.resource.labels["token"] = "sensitive-label";
	batch.evidence_job = meta.job_id();
	auto& event = batch.events.emplace_back();
	event.task.pid = meta.target_pid();
	event.task.comm = "sensitive-command";
	event.stack.emplace_back().function = "sensitive-frame";
	event.evidence_id = model::offcpu_evidence_id(batch, batch.evidence_job, 0);
	v1::Batch profile;
	wire::to_proto(batch, profile);
	causality::v1::FactBatch facts;
	facts.set_batch_id("sensitive-fact");
	auto& observation = *facts.add_events();
	observation.set_provider("etrace.offcpu");
	observation.set_job_id(meta.job_id());
	observation.set_host_id(meta.host_id());
	observation.mutable_id()->set_source_instance("sensitive-source");
	observation.mutable_id()->set_sequence(1);
	observation.mutable_observation()->set_evidence_ref(event.evidence_id);
	facts.add_events()->mutable_capabilities()->add_sources()->set_version("sensitive-build");
	ArchiveWriter original(path, meta);
	original.append(pb::FACT_BATCH, facts.SerializeAsString(), facts.batch_id());
	original.append(pb::BATCH, profile.SerializeAsString(), profile.id());
	auto parent = original.finish();
	auto dest = dir / "export";
	redact(ArchiveReader(path), dest);
	ArchiveReader reader(dest);
	EXPECT_EQ(reader.metadata().scope(), "redacted_regression");
	ASSERT_EQ(reader.metadata().parent_digests_size(), 1);
	EXPECT_EQ(reader.metadata().parent_digests(0), parent);
	EXPECT_NE(reader.metadata().session_id(), meta.session_id());
	ASSERT_EQ(reader.index().frames_size(), 3);
	EXPECT_EQ(contents(dest).find("sensitive"), std::string::npos);
	EXPECT_EQ(contents(dest).find(event.evidence_id), std::string::npos);
	validation::parse(profile, reader.read(1));
	validation::parse(facts, reader.read(2));
	auto result = wire::from_proto(profile);
	ASSERT_EQ(result.events.size(), 1u);
	EXPECT_EQ(result.events.front().task.pid, reader.metadata().target_pid());
	EXPECT_EQ(result.events.front().evidence_id, facts.events(0).observation().evidence_ref());
	EXPECT_EQ(facts.events(0).provider(), "etrace.offcpu");
	EXPECT_EQ(result.resource.node, facts.events(0).host_id());
	EXPECT_TRUE(facts.events(1).has_gap());
	EXPECT_NE(redact(ArchiveReader(path), dir / "other"), reader.id());
}

}  // namespace
}  // namespace etrace::recorder::test
