#include "recorder_fixture.h"

#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <future>
#include <thread>

#include "capture/publication.h"
#include "recorder/history.h"
#include "recorder/segment.h"

namespace etrace::recorder::test {
namespace {
using namespace std::chrono_literals;
class HistoryTest : public RecorderFixture {
public:
	HistoryOptions options;
	void SetUp() override {
		RecorderFixture::SetUp();
		options.state_dir = dir;
		options.segment_bytes = 4096;
		options.history_bytes = 16384;
		options.free_space_floor = 0;
	}
	fs::path find(const std::string& ext) const {
		for (const auto& file : fs::directory_iterator(dir / "history"))
			if (file.path().extension() == ext)
				return file.path();
		throw Error("missing history file");
	}
	static std::vector<std::string> batches(const fs::path& archive) {
		ArchiveReader reader(archive);
		std::vector<std::string> ids;
		for (const auto& frame : reader.index().frames())
			if (frame.kind() == pb::BATCH)
				ids.push_back(frame.batch_or_object_id());
		return ids;
	}
};

TEST_F(HistoryTest, RevisionChainAndIndexCursorRemainBoundToOriginalIncident) {
	History history(options, meta);
	history.append(pb::BATCH, batch("first"), "first");
	history.append(pb::BATCH, batch("second"), "second");
	history.pin("job", "request", 1s, 0ms);
	auto path = history.publish("job");
	auto first = capture::open_publication(dir, meta, "job", 1, "", 1);
	ASSERT_EQ(first.frames.size(), 1u);
	ASSERT_FALSE(first.next_cursor.empty());
	auto second = capture::open_publication(dir, meta, "job", 1, first.next_cursor, 1);
	ASSERT_EQ(second.frames.size(), 1u);
	EXPECT_GT(second.frames[0].ordinal, first.frames[0].ordinal);
	auto revised = ArchiveReader(path).metadata();
	revised.set_revision(2);
	revised.add_parent_digests(first.digest);
	fs::create_directory(dir / "revisions");
	ArchiveWriter out(dir / "revisions/job.r2.etrace", revised);
	out.finish();
	auto result = capture::open_publication(dir, meta, "job", 2, "", 0);
	EXPECT_GE(result.file.get(), 0);
	EXPECT_NE(result.digest, first.digest);
	EXPECT_THROW(capture::open_publication(dir, meta, "job", 2, first.next_cursor, 1), Conflict);
	auto other = meta;
	other.set_tenant("other");
	EXPECT_THROW(capture::open_publication(dir, other, "job", 1, "", 0), AccessDenied);
}

TEST_F(HistoryTest, LateProfileGetsImmutableRevisionAcrossRestart) {
	std::string original;
	{
		History history(options, meta);
		history.append(pb::BATCH, batch("first"), "first", "profile");
		std::this_thread::sleep_for(5ms);
		history.pin("incident", "request", 1s, 0ms);
		const ArchiveReader first(history.publish("incident"));
		original = first.id();
		const auto cutoff = first.metadata().trigger_unix_ns();
		auto append = [&](const std::string& id, int64_t end) {
			v1::Batch sample;
			sample.set_id(id);
			sample.set_window_start_unix_nano(end - 1000);
			sample.set_window_end_unix_nano(end);
			history.append(pb::BATCH, sample.SerializeAsString(), id, "profile");
		};
		append("unrelated", cutoff + 5000000);
		EXPECT_TRUE(history.ready().empty());
		append("late", cutoff - 10000);
		append("late", cutoff - 10000);
	}
	{
		History recovered(options, meta);
		ASSERT_EQ(recovered.ready(), std::vector<std::string>{"incident"});
		const auto path = recovered.publish("incident");
		EXPECT_EQ(path, dir / "revisions/incident.r2.etrace");
		const ArchiveReader reader(path);
		EXPECT_EQ(reader.metadata().revision(), 2u);
		ASSERT_EQ(reader.metadata().parent_digests_size(), 1);
		EXPECT_EQ(reader.metadata().parent_digests(0), original);
		EXPECT_EQ(batches(path), (std::vector<std::string>{"first", "late"}));
		EXPECT_TRUE(recovered.ready().empty());
		EXPECT_EQ(ArchiveReader(dir / "incidents/incident.r1.etrace").id(), original);
	}
	History restarted(options, meta);
	EXPECT_TRUE(restarted.ready().empty());
	EXPECT_EQ(restarted.incident_status("incident").revision, 2u);
	EXPECT_GE(capture::open_publication(dir, meta, "incident", 2, "", 0).file.get(), 0);
	EXPECT_EQ(restarted.stats().archive_bytes, fs::file_size(dir / "incidents/incident.r1.etrace") +
	                                                   fs::file_size(dir / "revisions/incident.r2.etrace"));
}

TEST_F(HistoryTest, ZeroLookbackPreservesOnlyTriggerAndDoesNotRearmAfterRecovery) {
	const std::string target = R"({"source_instance":"linux","sequence":"3"})";
	{
		History history(options, meta);
		history.append(pb::BATCH, batch("unrelated"), "unrelated", "profile");
		causality::v1::FactBatch facts;
		facts.set_batch_id("trigger");
		facts.mutable_trigger()->mutable_target()->set_source_instance("linux");
		facts.mutable_trigger()->mutable_target()->set_sequence(3);
		auto* event = facts.add_events();
		*event->mutable_id() = facts.trigger().target();
		event->set_host_id(meta.host_id());
		event->set_job_id(meta.job_id());
		history.append(pb::FACT_BATCH, facts.SerializeAsString(), facts.batch_id(), "facts");
		history.pin("alert", "once", 0ms, 0ms, target);
	}
	History recovered(options, meta);
	recovered.pin("alert", "once", 0ms, 0ms, target);
	const auto path = recovered.publish("alert");
	const ArchiveReader reader(path);
	EXPECT_EQ(reader.metadata().target(), target);
	EXPECT_TRUE(batches(path).empty());
	EXPECT_EQ(std::ranges::count(reader.index().frames(), pb::FACT_BATCH, &pb::FrameEntry::kind), 1);
	recovered.pin("alert", "once", 0ms, 0ms, target);
	EXPECT_TRUE(recovered.ready().empty());
	EXPECT_EQ(recovered.stats().pins, 0u);
	EXPECT_EQ(ArchiveReader(recovered.publish("alert")).id(), reader.id());
}

TEST_F(HistoryTest, DurableWithdrawalSurvivesRestartAndCannotReArm) {
	options.history_bytes = 4 << 20;
	{
		History history(options, meta);
		EXPECT_EQ(history.cancel_capture("missing"), "unknown");
		history.pin("job", "request", 0ms, 1s);
		const auto path = dir / "pins/job.pin";
		fs::copy_file(path, dir / "saved");
		EXPECT_EQ(history.cancel_capture("job"), "cancelled");
		EXPECT_EQ(history.cancel_capture("job"), "cancelled");
		fs::copy_file(dir / "saved", path);
	}
	History recovered(options, meta);
	EXPECT_EQ(recovered.status("job"), "cancelled");
	EXPECT_EQ(recovered.cancel_capture("job"), "cancelled");
	recovered.pin("job", "request", 0ms, 1s);
	EXPECT_THROW(recovered.pin("job", "different", 0ms, 1s), Conflict);
	EXPECT_TRUE(recovered.ready().empty());
	EXPECT_EQ(recovered.stats().pins, 0u);
	EXPECT_THROW(recovered.publish("job"), Error);
	recovered.pin("other", "request", 0ms, 0ms);
	recovered.publish("other");
	EXPECT_EQ(recovered.cancel_capture("other"), "published");
}

TEST_F(HistoryTest, SingleWriterPrivateJobScopeAndDuplicateKeys) {
	{
		History history(options, meta);
		EXPECT_THROW(History(options, meta), Error);
		history.append(pb::BATCH, batch("id"), "id");
		history.append(pb::BATCH, batch("id"), "id");
		EXPECT_THROW(history.append(pb::BATCH, batch("id", 1), "id"), Conflict);
		EXPECT_EQ(history.stats().archived, 1u);
		EXPECT_EQ(history.stats().duplicates, 1u);
		EXPECT_EQ(history.stats().conflicts, 1u);
		EXPECT_EQ(history.stats().wal_bytes, 0u);
		EXPECT_GT(history.stats().write_bytes, history.stats().history_bytes * 1.5);
		EXPECT_THROW(history.pin("../x", "r", 1s, 0ms), Error);
	}
	meta.set_tenant("other");
	EXPECT_THROW(History(options, meta), Error);
}

TEST_F(HistoryTest, DeliveryScopeSurvivesSessionRestartAndSeparatesEveryTargetBoundary) {
	meta.set_target_pid(41);
	meta.set_scope("pidns:100");
	const auto expected = scope_key(meta);
	meta.set_session_id("restart");
	EXPECT_EQ(scope_key(meta), expected);
	auto changed = [&](auto update) {
		auto other = meta;
		update(other);
		EXPECT_NE(scope_key(other), expected);
	};
	changed([](auto& m) { m.set_target_pid(42); });
	changed([](auto& m) { m.set_scope("pidns:101"); });
	changed([](auto& m) { m.set_process_generation("another-start"); });
	changed([](auto& m) { m.set_job_id("another-job"); });
	changed([](auto& m) { m.set_tenant("another-tenant"); });
	changed([](auto& m) { m.set_host_id("another-host"); });
	changed([](auto& m) { m.set_boot_id("another-boot"); });
	changed([](auto& m) { m.set_run_id("another-run"); });
	changed([](auto& m) { m.set_rank(0); });
	changed([](auto& m) { m.set_inventory_digest(std::string(64, 'a')); });
}

TEST_F(HistoryTest, SameStartTickDoesNotSharePinsOrBatchesAcrossPidsAndNamespaces) {
	options.history_bytes = 4 << 20;
	meta.set_scope("pidns:1");
	meta.set_target_pid(41);
	{
		History first(options, meta);
		first.append(pb::BATCH, batch("original"), "original");
		first.pin("first", "r", 1s, 1s);
	}
	meta.set_target_pid(42);
	{
		History second(options, meta);
		EXPECT_EQ(second.status("first"), "unknown");
		EXPECT_THROW(second.pin("first", "r", 1s, 0ms), Conflict);
		second.append(pb::BATCH, batch("second"), "second");
		second.pin("second", "r", 1s, 0ms);
		EXPECT_EQ(batches(second.publish("second")), std::vector<std::string>{"second"});
		EXPECT_EQ(batches(second.publish("first")), std::vector<std::string>{"original"});
		second.pin("pending", "r", 1s, 1s);
	}
	meta.set_scope("pidns:2");
	History third(options, meta);
	EXPECT_EQ(third.status("second"), "unknown");
	EXPECT_EQ(third.status("pending"), "unknown");
	third.cancel("pending");
	ASSERT_EQ(third.stats().pins, 1u);
	third.append(pb::BATCH, batch("second", 1), "second");
	third.append(pb::BATCH, batch("third"), "third");
	third.pin("third", "r", 1s, 0ms);
	EXPECT_EQ(batches(third.publish("third")), (std::vector<std::string>{"second", "third"}));
	EXPECT_EQ(batches(third.publish("pending")), std::vector<std::string>{"second"});
}

TEST_F(HistoryTest, PinnedUnionSurvivesRotationAndPublishIsIdempotent) {
	History history(options, meta);
	history.append(pb::BATCH, batch("a", 3000), "a");
	history.pin("one", "r", 2s, 0ms);
	history.pin("one", "r", 2s, 0ms);
	EXPECT_EQ(history.status("one"), "pending");
	auto bytes = history.stats().pinned_bytes;
	ASSERT_GT(bytes, 0u);
	EXPECT_EQ(history.stats().pins, 1u);
	EXPECT_THROW(history.pin("one", "other", 2s, 0ms), Conflict);
	history.pin("two", "r", 2s, 0ms);
	EXPECT_EQ(history.stats().pinned_bytes, bytes);
	EXPECT_THROW(history.pin("three", "r", 2s, 0ms), ArchiveLimit);
	for (int i = 0; i < 20; ++i) {
		auto id = std::to_string(i);
		history.append(pb::BATCH, batch(id, 3000), id);
	}
	EXPECT_LE(history.stats().history_bytes, options.history_bytes);
	EXPECT_GT(history.stats().evicted, 0u);
	auto path = history.publish("one");
	EXPECT_EQ(history.status("one"), "published");
	EXPECT_EQ(batches(path), std::vector<std::string>{"a"});
	EXPECT_EQ(history.stats().pinned_bytes, bytes);
	history.pin("one", "r", 2s, 0ms);
	EXPECT_EQ(history.publish("one"), path);
	history.cancel("two");
	EXPECT_EQ(history.stats().pins, 0u);
	EXPECT_EQ(history.stats().pinned_bytes, 0u);
}

TEST_F(HistoryTest, PostWindowIncludesNewSegmentsAndPublishingDoesNotBlockWriter) {
	options.history_bytes = 1 << 20;
	History history(options, meta);
	history.pin("incident", "r", 0ms, 100ms);
	EXPECT_THROW(history.publish("incident"), Error);
	history.append(pb::BATCH, batch("profile"), "profile");
	causality::v1::FactBatch facts;
	facts.set_batch_id("facts");
	facts.add_events()->set_job_id(meta.job_id());
	history.append(pb::FACT_BATCH, facts.SerializeAsString(), "facts", "facts");
	std::this_thread::sleep_for(110ms);
	EXPECT_EQ(history.ready(), std::vector<std::string>{"incident"});
	auto result = history.publish("incident", {}, [&](ArchiveWriter&, const auto& batches, bool truncated) {
		EXPECT_EQ(history.status("incident"), "publishing");
		EXPECT_EQ(batches.size(), 1u);
		EXPECT_FALSE(truncated);
		auto append = std::async(std::launch::async, [&] { history.append(pb::BATCH, batch("late"), "late"); });
		EXPECT_EQ(append.wait_for(2s), std::future_status::ready);
		append.get();
	});
	EXPECT_EQ(batches(result), std::vector<std::string>{"profile"});
	EXPECT_EQ(ArchiveReader(result).metadata().actual_after_ms(), 100u);
}

TEST_F(HistoryTest, CrossBootKeepsOldPinnedEvidenceButEndsPostWindow) {
	options.history_bytes = 4 << 20;
	{
		History h(options, meta);
		h.append(pb::BATCH, batch("old"), "old");
		h.pin("incident", "r", 1s, 1s);
	}
	meta.set_boot_id("new");
	History recovered(options, meta);
	recovered.append(pb::BATCH, batch("new"), "new");
	EXPECT_EQ(recovered.status("incident"), "unknown");
	recovered.cancel("incident");
	EXPECT_EQ(recovered.stats().pins, 1u);
	auto archive = recovered.publish("incident");
	EXPECT_EQ(recovered.status("incident"), "unknown");
	ArchiveReader reader(archive);
	EXPECT_EQ(reader.metadata().boot_id(), "boot-id");
	EXPECT_TRUE(reader.metadata().interrupted());
	EXPECT_NE(std::ranges::find(reader.metadata().gaps(), "post_window_interrupted"),
	          reader.metadata().gaps().end());
	EXPECT_EQ(batches(archive), std::vector<std::string>{"old"});
}

TEST_F(HistoryTest, CrossBootReattachesUnindexedSegmentAndPendingWalBeforeSealingPin) {
	options.history_bytes = 4 << 20;
	for (bool wal_only : {false, true}) {
		const std::string id = wal_only ? "wal" : "segment";
		const auto pin = dir / "pins" / (id + ".pin");
		std::string prior;
		{
			History history(options, meta);
			history.pin(id, "r", 0ms, 1s);
			prior = contents(pin);
			history.append(pb::BATCH, batch(id), id);
		}
		io::replace(pin, prior);
		if (wal_only) {
			const auto active = find(".active");
			auto pending = contents(active);
			ASSERT_GT(pending.size(), internal::commit_bytes);
			pending.resize(pending.size() - internal::commit_bytes);
			io::replace(dir / "wal/pending", pending);
			io::remove(active);
		}
		meta.set_boot_id("after-" + id);
		History recovered(options, meta);
		ASSERT_EQ(recovered.ready(), std::vector<std::string>{id});
		const auto archive = recovered.publish(id);
		EXPECT_TRUE(ArchiveReader(archive).metadata().interrupted());
		EXPECT_EQ(batches(archive), std::vector<std::string>{id});
	}
}

TEST_F(HistoryTest, UnscopedPrivateRecordsCannotBeReboundToTheCurrentProcess) {
	{
		History history(options, meta);
		history.append(pb::BATCH, batch("legacy"), "legacy");
		history.pin("old", "r", 1s, 0ms);
	}
	const auto segment = find(".seg");
	internal::Record record;
	internal::scan(segment, options.segment_bytes, false, [&](const auto& saved, auto) { record = saved; });
	record.clear_scope_key();
	const auto raw = internal::encode(record);
	io::remove(segment);
	internal::commit(segment, 0, raw);
	io::replace(dir / "wal/pending", raw);
	History restarted(options, meta);
	EXPECT_EQ(restarted.stats().quarantined, 2u);
	EXPECT_EQ(restarted.stats().archived, 0u);
	const auto archive = restarted.publish("old");
	EXPECT_TRUE(batches(archive).empty());
	ArchiveReader reader(archive);
	EXPECT_NE(std::ranges::find(reader.metadata().gaps(), "missing_segment"), reader.metadata().gaps().end());
}

TEST_F(HistoryTest, ReplaysDurableWalAfterTruncationAndDeduplicatesLostAck) {
	for (bool committed : {false, true}) {
		auto id = committed ? "done" : "pending";
		{
			History history(options, meta);
			history.append(pb::BATCH, batch(id), id);
		}
		auto path = find(".active");
		auto bytes = contents(path);
		ASSERT_GT(bytes.size(), internal::commit_bytes);
		bytes.resize(bytes.size() - internal::commit_bytes);
		io::replace(dir / "wal/pending", bytes);
		if (!committed)
			fs::resize_file(path, bytes.size());
		History recovered(options, meta);
		EXPECT_FALSE(fs::exists(dir / "wal/pending"));
		EXPECT_EQ(recovered.stats().archived, committed ? 2u : 1u);
		if (committed)
			EXPECT_EQ(recovered.stats().duplicates, 1u);
		else
			EXPECT_GT(recovered.stats().quarantined, 0u);
		recovered.pin(id, "r", 60s, 0ms);
		auto ids = batches(recovered.publish(id));
		EXPECT_EQ(std::ranges::count(ids, id), 1);
	}
}
TEST_F(HistoryTest, IsolatesUncommittedTailAndCorruptSealedSegment) {
	{
		History history(options, meta);
		history.append(pb::BATCH, batch("one"), "one");
		auto file = io::open(find(".active"), O_WRONLY | O_APPEND);
		file.write("uncommitted tail");
		file.sync();
	}
	{
		History recovered(options, meta);
		EXPECT_EQ(recovered.stats().archived, 1u);
		EXPECT_EQ(recovered.stats().quarantined, 1u);
		recovered.pin("incident", "r", 1s, 0ms);
	}
	auto file = io::open(find(".seg"), O_WRONLY);
	ASSERT_EQ(::pwrite(file.get(), "?", 1, 50), 1);
	file.sync();
	History recovered(options, meta);
	EXPECT_EQ(recovered.stats().quarantined, 1u);
	EXPECT_EQ(recovered.stats().archived, 0u);
	ArchiveReader reader(recovered.publish("incident"));
	EXPECT_NE(std::ranges::find(reader.metadata().gaps(), "missing_segment"), reader.metadata().gaps().end());
}

TEST_F(HistoryTest, ProcessKillAfterPinAndCrashAfterRenameRecoverOnePublication) {
	pid_t child = ::fork();
	ASSERT_GE(child, 0);
	if (!child) {
		History history(options, meta);
		history.append(pb::BATCH, batch("a"), "a");
		history.pin("incident", "r", 1s, 0ms);
		::kill(::getpid(), SIGKILL);
		::_exit(2);
	}
	int status = 0;
	ASSERT_EQ(::waitpid(child, &status, 0), child);
	ASSERT_TRUE(WIFSIGNALED(status));
	ASSERT_EQ(WTERMSIG(status), SIGKILL);
	auto pin = dir / "pins/incident.pin";
	std::string saved = contents(pin), id;
	{
		History recovered(options, meta);
		ASSERT_EQ(recovered.stats().pins, 1u);
		id = ArchiveReader(recovered.publish("incident")).id();
	}
	io::replace(pin, saved);
	History recovered(options, meta);
	EXPECT_EQ(recovered.stats().pins, 0u);
	EXPECT_FALSE(fs::exists(pin));
	EXPECT_EQ(ArchiveReader(recovered.publish("incident")).id(), id);
}

TEST_F(HistoryTest, RefusesOversizeAndExhaustedWriteBudgetWithoutTrimmingPins) {
	options.write_bytes_per_second = 8192;
	History history(options, meta);
	EXPECT_THROW(history.append(pb::BATCH, batch("huge", 4096), "huge"), ArchiveLimit);
	history.append(pb::BATCH, batch("a", 3000), "a");
	history.pin("one", "r", 2s, 0ms);
	EXPECT_THROW(history.append(pb::BATCH, batch("b", 3000), "b"), ArchiveLimit);
	EXPECT_EQ(history.stats().dropped, 2u);
	EXPECT_EQ(batches(history.publish("one")), std::vector<std::string>{"a"});
}

TEST_F(HistoryTest, InterruptedPublicationKeepsPinAndCancelsOutput) {
	History history(options, meta);
	history.append(pb::BATCH, batch("a"), "a");
	history.pin("incident", "request", 2s, 0ms);
	std::stop_source stop;
	stop.request_stop();
	EXPECT_THROW(history.publish("incident", {}, {}, stop.get_token()), Error);
	EXPECT_EQ(history.stats().pins, 1u);
	EXPECT_EQ(history.stats().working_bytes, 0u);
	EXPECT_TRUE(fs::is_empty(dir / "incidents"));
	EXPECT_EQ(batches(history.publish("incident")), std::vector<std::string>{"a"});
}

TEST_F(HistoryTest, ClippedRangeDoesNotCountAnIsolatedOldPinAsContinuousHistory) {
	options.history_bytes = 8192;
	History history(options, meta);
	history.append(pb::BATCH, batch("kept", 3000), "kept");
	history.pin("old", "r", 1s, 0ms);
	std::this_thread::sleep_for(30ms);
	history.append(pb::BATCH, batch("middle", 3000), "middle");
	history.append(pb::BATCH, batch("tail", 3000), "tail");
	ASSERT_EQ(history.stats().evicted, 1u);
	history.pin("new", "r", 1s, 0ms);
	ArchiveReader reader(history.publish("new"));
	EXPECT_NE(std::ranges::find(reader.metadata().gaps(), "history_clipped"), reader.metadata().gaps().end());
	EXPECT_LT(reader.metadata().available_before_ms(), history.stats().available_before_ms + 1);
	auto original = ArchiveReader(history.publish("old"));
	EXPECT_GE(reader.metadata().trigger_monotonic_ns() - original.metadata().trigger_monotonic_ns(),
	          30000000 + 1000000 * static_cast<int64_t>(reader.metadata().available_before_ms()));
}

TEST_F(HistoryTest, CapabilityHeartbeatCannotStandInForAttributedSourceEvidence) {
	meta.add_expected_sources("sdk");
	meta.add_expected_sources("etrace-linux");
	History history(options, meta);
	causality::v1::FactBatch batch;
	batch.set_batch_id("facts");
	auto* heartbeat = batch.add_events();
	heartbeat->set_provider("etrace-pytorch");
	heartbeat->mutable_capabilities();
	auto* wait = batch.add_events();
	wait->set_provider("etrace-linux");
	wait->mutable_wait();
	history.append(pb::FACT_BATCH, batch.SerializeAsString(), batch.batch_id(), "facts");
	history.pin("window", "r", 1s, 0ms);
	ArchiveReader reader(history.publish("window"));
	ASSERT_EQ(reader.metadata().missing_sources_size(), 1);
	EXPECT_EQ(reader.metadata().missing_sources(0), "sdk");
	pb::CoverageLedger ledger;
	ASSERT_TRUE(ledger.ParseFromString(reader.read(2)));
	EXPECT_EQ(ledger.persisted(), 1u);
	EXPECT_EQ(ledger.archived(), 1u);
	EXPECT_EQ(ledger.exported(), 0u);
}

TEST_F(HistoryTest, SnapshotPreparationFailuresConsumeThePublicationRetryBudget) {
	History history(options, meta);
	history.append(pb::BATCH, batch("a"), "a");
	history.pin("incident", "request", 2s, 0ms);
	const auto obstacle = dir / "pins/incident.pin.tmp";
	ASSERT_TRUE(fs::create_directory(obstacle));
	for (int i = 0; i < 3; ++i) {
		EXPECT_EQ(history.ready(), std::vector<std::string>{"incident"});
		EXPECT_THROW(history.publish("incident"), Error);
	}
	EXPECT_EQ(history.status("incident"), "failed");
	EXPECT_TRUE(history.ready().empty());
	EXPECT_GT(history.stats().pinned_bytes, 0u);
	ASSERT_TRUE(fs::remove(obstacle));
	EXPECT_THROW(history.publish("incident"), ArchiveLimit);
	EXPECT_TRUE(fs::is_empty(dir / "incidents"));
}

TEST_F(HistoryTest, CommittedArchiveRetriesOnlyPinRemovalAndChargesBytesOnce) {
	History history(options, meta);
	history.append(pb::BATCH, batch("a"), "a");
	history.pin("incident", "request", 2s, 0ms);
	const auto pin = dir / "pins/incident.pin";
	const auto backup = dir / "pin.backup";
	EXPECT_THROW(history.publish("incident", {},
	                             [&](auto&, const auto&, bool) {
		                             fs::rename(pin, backup);
		                             EXPECT_TRUE(fs::create_directory(pin));
	                             }),
	             Error);
	const auto path = dir / "incidents/incident.r1.etrace";
	const auto digest = ArchiveReader(path).id();
	EXPECT_EQ(history.status("incident"), "published");
	EXPECT_EQ(history.ready(), std::vector<std::string>{"incident"});
	EXPECT_GT(history.stats().pinned_bytes, 0u);
	ASSERT_TRUE(fs::remove(pin));
	fs::rename(backup, pin);
	const auto published = history.publish("incident", {}, [](auto&, const auto&, bool) { ADD_FAILURE(); });
	EXPECT_EQ(ArchiveReader(published).id(), digest);
	EXPECT_EQ(history.stats().archive_bytes, fs::file_size(path));
	EXPECT_EQ(history.stats().pinned_bytes, 0u);
	EXPECT_EQ(history.stats().pins, 0u);
	EXPECT_TRUE(history.ready().empty());
	EXPECT_FALSE(fs::exists(pin));
}

TEST_F(HistoryTest, FailedPublicationHasBoundedRetriesAndPreservesEvidence) {
	History history(options, meta);
	history.append(pb::BATCH, batch("a"), "a");
	history.pin("incident", "request", 2s, 0ms);
	for (int i = 0; i < 3; ++i)
		EXPECT_THROW(history.publish("incident", {}, [](auto&, const auto&, bool) { throw Error("failed"); }),
		             Error);
	EXPECT_EQ(history.status("incident"), "failed");
	EXPECT_TRUE(history.ready().empty());
	EXPECT_GT(history.stats().pinned_bytes, 0u);
	history.cancel("incident");
	EXPECT_EQ(history.status("incident"), "unknown");
}

}  // namespace
}  // namespace etrace::recorder::test
