#include <gtest/gtest.h>

#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <fstream>
#include <semaphore>

#include "agent/delivery/dispatch.h"
#include "agent/delivery/flow_control.h"
#include "agent/source/process_scope.h"
#include "app/agent.h"
#include "capture/forward.h"
#include "capture/forward_queue.h"
#include "platform/digest.h"
#include "platform/hex.h"
#include "recorder_fixture.h"
#include "testutil.h"
#include "wire/wire.h"

namespace etrace::capture {
namespace {
namespace fs = std::filesystem;
namespace pb = recorder::pb;
namespace v1 = causality::v1;
using agent::delivery::Payload;

TEST(LiveSchedule, BoundsAdmissionsAndPreventsStarvation) {
	LiveSchedule schedule;
	std::array<int, 3> counts{};
	for (size_t i = 0; i < 70; ++i)
		++counts.at(schedule.next());
	EXPECT_EQ(counts, (std::array<int, 3>{40, 20, 10}));
	EXPECT_FALSE(LiveSchedule::admits(2, 750, 1, 1000, 0));
	EXPECT_TRUE(LiveSchedule::admits(1, 750, 1, 1000, 0));
	EXPECT_FALSE(LiveSchedule::admits(1, 938, 1, 1000, 0));
	EXPECT_TRUE(LiveSchedule::admits(0, 999, 1, 1000, 4095));
	EXPECT_FALSE(LiveSchedule::admits(0, 0, 1, 1000, 4096));
	EXPECT_FALSE(LiveSchedule::admits(0, UINT64_MAX, 1, 1000, 0));
}

TEST(LiveSchedule, RecoveryReservesTheWholeRecordAcrossRetries) {
	using agent::delivery::RecoveryBudget;
	EXPECT_THROW(RecoveryBudget(0), Error);
	RecoveryBudget budget(1024);
	const auto start = RecoveryBudget::Clock::now();
	ASSERT_TRUE(budget.admit(start, 2048));
	EXPECT_FALSE(budget.admit(start + 1s, 1));
	EXPECT_TRUE(budget.admit(start + 2s, 256));
	EXPECT_FALSE(budget.admit(start + 2s, 100));
	EXPECT_TRUE(budget.admit(start + 2250ms, 100));
	EXPECT_FALSE(budget.admit(start + 3s, SIZE_MAX));
	EXPECT_EQ(budget.charged_bytes(), 2048u + 256u + 100u);
}

class Destination : public agent::delivery::Facts {
public:
	agent::delivery::RecoveryBudget* recovery_budget() const override { return recovery; }
	agent::delivery::RecoveryBudget* recovery = nullptr;
	int payload_limit() const override { return 8 << 20; }
	agent::delivery::Destination destination() const override { return agent::delivery::Destination::collector; }
	v1::ContractCapabilities capabilities(std::stop_token) override { return {}; }
	v1::PlanAssignment poll_plan(std::stop_token, const v1::PlanRequest&) override { return {}; }
	void report_outcome(std::stop_token, const v1::PlanOutcome&) override { FAIL(); }
	void export_facts(std::stop_token, const v1::FactBatch& batch) override {
		if (stop)
			stop->request_stop();
		delivered.emplace(batch.batch_id(), batch.SerializeAsString());
	}
	std::stop_source* stop = nullptr;
	std::map<std::string, std::string> delivered;
};

class Forward : public recorder::test::RecorderFixture {
public:
	void SetUp() override {
		RecorderFixture::SetUp();
		opts.enabled = true;
		opts.tenant = meta.tenant();
		opts.archive_interval = 1s;
		opts.history.state_dir = dir / "history";
		opts.history.free_space_floor = 1;
		facts.job_id = meta.job_id();
		facts.target_pid = getpid();
	}

	model::Batch wait() const {
		model::Batch b;
		b.id = random_hex(16);
		b.resource = {meta.host_id(), meta.session_id(), "test", {}};
		b.window_start = now() - 1s;
		b.window_end = b.window_start + 100ms;
		auto& e = b.events.emplace_back();
		e.task.pid = getpid();
		e.task.tid = getpid();
		e.reason = model::OffCPUReason::blocked;
		e.start = b.window_start;
		e.end = b.window_end;
		return b;
	}

	void bind_target() {
		v1::ExecutionScope scope;
		std::string boot;
		ASSERT_TRUE(std::ifstream("/proc/sys/kernel/random/boot_id") >> boot);
		ASSERT_TRUE(agent::read_process_scope("/proc/self", boot, meta.host_id(), facts.target_pid, scope));
		meta.set_session_id(random_hex(16));
		meta.set_target_pid(facts.target_pid);
		meta.set_scope("pidns:" + std::to_string(scope.pid_namespace()));
		meta.set_process_generation(std::to_string(scope.process().generation()));
		meta.set_boot_id(boot);
		meta.set_run_id(meta.job_id());
	}

	enum class Crash { memory, persisted, committed, acknowledged, pinned };
	void verify_recovery(Crash boundary) {
		bind_target();
		const auto child = ::fork();
		ASSERT_GE(child, 0);
		if (!child) {
			try {
				recorder::History history(opts.history, meta);
				ForwardQueue queue(opts.history, meta);
				ForwardPeriod period(opts.history, meta, history);
				auto stop = [boundary](Crash point) {
					if (boundary == point)
						::kill(::getpid(), SIGKILL);
				};
				stop(Crash::memory);
				queue.stage(history, pb::BATCH, "held", batch("held"));
				stop(Crash::persisted);
				if (boundary == Crash::committed) {
					history.append(pb::BATCH, batch("held"), "held", "profile");
					stop(Crash::committed);
				}
				if (!queue.deliver(history, 1s))
					::_exit(2);
				stop(Crash::acknowledged);
				const auto marker = opts.history.state_dir / ".forward-active";
				const auto prior = contents(marker);
				period.committed();
				period.seal(history);
				recorder::io::replace(marker, prior);
				stop(Crash::pinned);
			} catch (const std::exception& e) {
				std::fprintf(stderr, "mirror crash setup failed: %s\n", e.what());
			}
			::_exit(3);
		}
		int status = 0;
		ASSERT_EQ(::waitpid(child, &status, 0), child);
		ASSERT_TRUE(WIFSIGNALED(status));
		ASSERT_EQ(WTERMSIG(status), SIGKILL);
		ForwardArchive restarted(opts, facts, meta.host_id(), "test", true, deps);
		ASSERT_TRUE(testing::wait_for([&] { return restarted.stats().published > 0; }));
		restarted.close();
		EXPECT_EQ(restarted.stats().recovered,
		          boundary == Crash::persisted || boundary == Crash::committed ? 1u : 0u);
		EXPECT_EQ(restarted.stats().pending_bytes, 0u);
		EXPECT_EQ(restarted.stats().durable, 0u);
		unsigned copies = 0;
		for (const auto& item : fs::directory_iterator(opts.history.state_dir / "incidents")) {
			recorder::ArchiveReader reader(item.path());
			const auto& gaps = reader.metadata().gaps();
			EXPECT_NE(std::ranges::find(gaps, "previous_delivery_uncertain"), gaps.end());
			for (const auto& frame : reader.index().frames()) {
				if (frame.kind() == pb::BATCH) {
					EXPECT_EQ(frame.session_id(), meta.session_id());
					EXPECT_EQ(reader.read(frame.ordinal()), batch("held"));
					++copies;
				}
			}
		}
		EXPECT_EQ(copies, boundary == Crash::memory ? 0u : 1u);
	}

	telemetry::Registry metrics{false};
	agent::Deps deps{log::Logger::discard(), metrics, "/proc"};
	ForwardOptions opts;
	agent::FactOptions facts;
};

TEST_F(Forward, DualModeIsOptInAndRequiresIndependentAuthenticatedDestinations) {
	app::agent::Config cfg;
	cfg.node = "node-a";
	cfg.spool.dir = (dir / "remote").string();
	cfg.exporter.driver = "grpc";
	cfg.exporter.options["target"] = "collector:4317";
	cfg.exporter.options["token"] = random_hex(32);
	cfg.exporter.options["tls"]["enabled"] = true;
	config::Plugin source;
	source.driver = "offcpu";
	source.options["target_pid"] = getpid();
	cfg.sources.push_back(source);
	cfg.causality = facts;
	EXPECT_FALSE(cfg.archive_and_forward.enabled);
	ASSERT_NO_THROW(cfg.validate());
	cfg.archive_and_forward = opts;
	ASSERT_NO_THROW(cfg.validate());
	cfg.archive_and_forward.history.state_dir = dir / "remote" / "history";
	EXPECT_THROW(cfg.validate(), Error);
	cfg.archive_and_forward = opts;
	cfg.sources.front().options["target_pid"] = 0;
	EXPECT_THROW(cfg.validate(), Error);
	cfg.sources.front().options["target_pid"] = getpid();
	cfg.exporter.options["target"] = "";
	EXPECT_THROW(cfg.validate(), Error);
	cfg.exporter.options["target"] = "collector:4317";
	cfg.exporter.options["tls"]["enabled"] = false;
	EXPECT_THROW(cfg.validate(), Error);
	EXPECT_FALSE(fs::exists(opts.history.state_dir));
}

TEST_F(Forward, InterruptedBeforeSyncReportsUnknownCoverage) {
	verify_recovery(Crash::memory);
}
TEST_F(Forward, RecoversSyncedQueueBeforeHistoryCommit) {
	verify_recovery(Crash::persisted);
}
TEST_F(Forward, LostQueueAckReusesOriginalHistoryCommit) {
	verify_recovery(Crash::committed);
}
TEST_F(Forward, RecoversAcknowledgedHistoryBeforePeriodicPin) {
	verify_recovery(Crash::acknowledged);
}
TEST_F(Forward, CommittedPinSupersedesOldPeriodicCheckpoint) {
	verify_recovery(Crash::pinned);
}

TEST_F(Forward, TriggerAckRequiresDurablePinAndReplaysIdempotently) {
	bind_target();
	const auto incident = sha256_hex(meta.session_id() + "/trigger");
	v1::FactBatch trigger;
	trigger.set_batch_id("trigger");
	trigger.mutable_trigger();
	opts.history.max_pins = 1;
	{
		recorder::History history(opts.history, meta);
		ForwardQueue queue(opts.history, meta);
		history.pin("blocker", "blocker", 1s, 0ms);
		queue.stage(history, pb::FACT_BATCH, "trigger", trigger.SerializeAsString());
		EXPECT_THROW(queue.deliver(history, 1s), recorder::ArchiveLimit);
		EXPECT_EQ(queue.pending(), 1u);
		EXPECT_EQ(history.stats().archived, 1u);
		history.cancel("blocker");
		history.pin(incident, incident, 1s, 0ms);
	}
	meta.set_session_id(random_hex(16));
	recorder::History history(opts.history, meta);
	ForwardQueue queue(opts.history, meta);
	ASSERT_TRUE(queue.deliver(history, 1s));
	EXPECT_EQ(queue.pending(), 0u);
	EXPECT_EQ(history.stats().archived, 1u);
	EXPECT_EQ(history.stats().duplicates, 1u);
	EXPECT_EQ(history.ready(), std::vector<std::string>{incident});
}

TEST_F(Forward, PriorNamespaceAndCorruptQueueAreQuarantined) {
	bind_target();
	{
		recorder::History history(opts.history, meta);
		ForwardQueue queue(opts.history, meta);
		queue.stage(history, pb::BATCH, "old", batch("old"));
		queue.stage(history, pb::BATCH, "damaged", batch("damaged"));
	}
	std::vector<fs::path> entries;
	for (const auto& item : fs::directory_iterator(opts.history.state_dir / "mirror-profile"))
		entries.push_back(item.path());
	ASSERT_EQ(entries.size(), 2u);
	std::ranges::sort(entries);
	recorder::io::replace(entries.back(), "corruption");
	meta.set_scope("pidns:other");
	recorder::History history(opts.history, meta);
	ForwardQueue queue(opts.history, meta);
	EXPECT_THROW(queue.deliver(history, 1s), recorder::InvalidArchive);
	EXPECT_FALSE(queue.deliver(history, 1s));
	EXPECT_EQ(queue.quarantined(), 2u);
	EXPECT_EQ(queue.pending(), 0u);
	EXPECT_EQ(history.stats().archived, 0u);
}

TEST_F(Forward, QueueWriteFailureCannotAdvanceDurableReceipt) {
	ForwardArchive mirror(opts, facts, meta.host_id(), "test", true, deps);
	const auto directory = opts.history.state_dir / "mirror-profile";
	const auto backup = opts.history.state_dir / "offline";
	fs::rename(directory, backup);
	auto failed = mirror.submit(Payload::profile, "failed", batch("failed"));
	ASSERT_TRUE(failed);
	ASSERT_EQ(failed->wait_for(2s), std::future_status::ready);
	EXPECT_EQ(failed->get(), ForwardReceipt::failed);
	ASSERT_TRUE(testing::wait_for([&] { return mirror.stats().lost == 1; }));
	EXPECT_EQ(mirror.stats().accepted, 1u);
	EXPECT_EQ(mirror.stats().durable, 0u);
	EXPECT_EQ(mirror.stats().archived, 0u);
	EXPECT_EQ(mirror.stats().persistence_failures, 1u);
	fs::rename(backup, directory);
	auto receipt = mirror.submit(Payload::profile, "ok", batch("ok"));
	ASSERT_TRUE(receipt);
	ASSERT_EQ(receipt->wait_for(2s), std::future_status::ready);
	EXPECT_EQ(receipt->get(), ForwardReceipt::durable);
	ASSERT_TRUE(testing::wait_for([&] { return mirror.stats().published > 0; }));
	mirror.close();
	EXPECT_EQ(mirror.stats().durable, 1u);
	EXPECT_EQ(mirror.stats().archived, 1u);
	EXPECT_EQ(mirror.stats().pending_bytes, 0u);
	const auto archive = fs::directory_iterator(opts.history.state_dir / "incidents")->path();
	recorder::ArchiveReader reader(archive);
	const auto& gaps = reader.metadata().gaps();
	EXPECT_NE(std::ranges::find(gaps, "mirror_persistence_failed"), gaps.end());
	EXPECT_TRUE(fs::exists(opts.history.state_dir / ".forward-active"));
	EXPECT_FALSE(mirror.submit(Payload::profile, "closed", batch("closed")));
}

TEST_F(Forward, DurableReceiptDoesNotAssumeHistoryValidationOrRemoteAck) {
	ForwardArchive mirror(opts, facts, meta.host_id(), "test", true, deps);
	auto receipt = mirror.submit(Payload::profile, "declared", batch("different"));
	ASSERT_TRUE(receipt);
	ASSERT_EQ(receipt->wait_for(2s), std::future_status::ready);
	EXPECT_EQ(receipt->get(), ForwardReceipt::durable);
	ASSERT_TRUE(testing::wait_for([&] { return mirror.stats().quarantined == 1; }));
	mirror.close();
	EXPECT_EQ(mirror.stats().accepted, 1u);
	EXPECT_EQ(mirror.stats().durable, 1u);
	EXPECT_EQ(mirror.stats().archived, 0u);
	EXPECT_EQ(mirror.stats().lost, 1u);
	EXPECT_EQ(mirror.stats().pending_bytes, 0u);
}

TEST_F(Forward, PermanentPayloadLimitIsQuarantinedWithoutBlockingTheNextRecord) {
	ForwardArchive mirror(opts, facts, meta.host_id(), "test", true, deps);
	mirror.offer(Payload::profile, "bad", batch("bad", 65537));
	mirror.offer(Payload::profile, "ok", batch("ok"));
	ASSERT_TRUE(testing::wait_for([&] { return mirror.stats().archived == 1; }));
	mirror.close();
	EXPECT_EQ(mirror.stats().durable, 2u);
	EXPECT_EQ(mirror.stats().quarantined, 1u);
	EXPECT_EQ(mirror.stats().pending_bytes, 0u);
}

TEST_F(Forward, ReducingQueueBudgetCannotTrimPreviouslyDurableRecords) {
	bind_target();
	recorder::History history(opts.history, meta);
	{
		ForwardQueue queue(opts.history, meta);
		queue.stage(history, pb::BATCH, "held", batch("held", 4096));
	}
	auto smaller = opts.history;
	smaller.wal_bytes = smaller.segment_bytes + 4096;
	EXPECT_THROW(ForwardQueue(smaller, meta), recorder::ArchiveLimit);
	ForwardQueue restored(opts.history, meta);
	EXPECT_EQ(restored.pending(), 1u);
	EXPECT_TRUE(restored.deliver(history, 1s));
	EXPECT_EQ(restored.pending(), 0u);
}

TEST_F(Forward, ConcurrentSubmitAndCloseResolveAllAdmittedReceipts) {
	ForwardArchive mirror(opts, facts, meta.host_id(), "test", true, deps);
	std::vector<std::future<std::vector<std::future<ForwardReceipt>>>> writers;
	for (int i = 0; i < 4; ++i) {
		writers.push_back(std::async(std::launch::async, [&, i] {
			std::vector<std::future<ForwardReceipt>> receipts;
			for (int j = 0; j < 64; ++j) {
				auto id = std::to_string(i * 64 + j);
				if (auto receipt = mirror.submit(Payload::profile, id, batch(id)))
					receipts.push_back(std::move(*receipt));
			}
			return receipts;
		}));
	}
	ASSERT_TRUE(testing::wait_for([&] { return mirror.stats().accepted != 0; }));
	mirror.close();
	uint64_t committed = 0, admitted = 0;
	for (auto& writer : writers) {
		for (auto& receipt : writer.get()) {
			ASSERT_EQ(receipt.wait_for(1s), std::future_status::ready);
			const auto result = receipt.get();
			++admitted;
			if (result == ForwardReceipt::durable)
				++committed;
			else
				EXPECT_EQ(result, ForwardReceipt::stopped);
		}
	}
	EXPECT_EQ(mirror.stats().accepted, admitted);
	EXPECT_EQ(mirror.stats().durable, committed);
	EXPECT_EQ(mirror.stats().queued_bytes, 0u);
}

TEST_F(Forward, OptionalProfilesCannotConsumeReservedFactAndOutcomeCapacity) {
	bind_target();
	opts.history.segment_bytes = 1 << 20;
	opts.history.wal_bytes = 2 << 20;
	recorder::History history(opts.history, meta);
	ForwardQueue queue(opts.history, meta);
	EXPECT_THROW(queue.stage(history, pb::BATCH, "oversized", batch("oversized", 800 << 10)),
	             recorder::ArchiveLimit);
	etrace::v1::Batch profile;
	profile.set_id("profile");
	for (int i = 0; i < 14; ++i)
		(*profile.mutable_resource()->mutable_labels())[std::to_string(i)] = std::string(50 << 10, 'x');
	queue.stage(history, pb::BATCH, "profile", profile.SerializeAsString());
	v1::FactBatch facts;
	facts.set_batch_id("facts");
	queue.stage(history, pb::FACT_BATCH, "facts", facts.SerializeAsString());
	pb::PlanJournal receipt;
	receipt.set_plan_id("id");
	receipt.set_event_kind("APPLIED");
	queue.stage(history, pb::PLAN_JOURNAL, "outcome", receipt.SerializeAsString());
	EXPECT_EQ(queue.pending(), 3u);
	ASSERT_TRUE(queue.deliver(history, 1s));
	ASSERT_TRUE(queue.deliver(history, 1s));
	ASSERT_TRUE(queue.deliver(history, 1s));
	EXPECT_EQ(queue.bytes(), 0u);
	history.pin("all", "r", 2s, 0ms);
	recorder::ArchiveReader reader(history.publish("all"));
	ASSERT_GE(reader.index().frames_size(), 3);
	EXPECT_EQ(reader.index().frames(0).kind(), pb::PLAN_JOURNAL);
	EXPECT_EQ(reader.index().frames(1).kind(), pb::FACT_BATCH);
	EXPECT_EQ(reader.index().frames(2).kind(), pb::BATCH);
}

TEST_F(Forward, StalledOutcomeCannotBlockFactDeliveryDuringRecovery) {
	class WaitingDestination final : public Destination {
	public:
		void report_outcome(std::stop_token, const v1::PlanOutcome&) override {
			observed = sent.try_acquire_for(2s);
			done.release();
		}
		void export_facts(std::stop_token, const v1::FactBatch&) override { sent.release(); }
		std::counting_semaphore<1024> sent{0};
		std::binary_semaphore done{0};
		bool observed = false;
	};
	const auto path = dir / "remote";
	const auto key = sha256_hex(facts.job_id + "\n" + meta.host_id()).substr(0, 24);
	{
		spool::Spool queue((path / ("outcomes-" + key)).string(), 1 << 20);
		v1::PlanOutcome outcome;
		outcome.set_host(meta.host_id());
		outcome.set_job_id(facts.job_id);
		outcome.set_observed_ns(unix_nano(now()));
		queue.put(outcome.SerializeAsString());
	}
	agent::delivery::RecoveryBudget budget(1024);
	auto destination = std::make_unique<WaitingDestination>();
	auto* remote = destination.get();
	remote->recovery = &budget;
	agent::FactRuntime runtime(facts, std::move(destination), meta.host_id(), path.string(), 16 << 20, {}, deps);
	auto sample = wait();
	runtime.observe(sample);
	runtime.finish();
	std::jthread sender([&](std::stop_token token) { runtime.ship(token); });
	ASSERT_TRUE(remote->done.try_acquire_for(5s));
	sender.request_stop();
	sender.join();
	EXPECT_TRUE(remote->observed);
}

TEST_F(Forward, BacklogCannotConsumeTheLiveReservation) {
	const auto path = dir / "remote";
	const auto wal = path / ("facts-" + sha256_hex(facts.job_id).substr(0, 24));
	{
		spool::Spool queue(wal.string(), 16 << 20);
		v1::FactBatch batch;
		batch.set_batch_id("recovered");
		batch.add_events()->set_provider("test");
		queue.put(batch.SerializeAsString());
	}
	agent::delivery::RecoveryBudget budget(1);
	ASSERT_TRUE(budget.admit(agent::delivery::RecoveryBudget::Clock::now(), 3600));
	auto transport = std::make_unique<Destination>();
	auto* remote = transport.get();
	remote->recovery = &budget;
	std::stop_source stop;
	remote->stop = &stop;
	{
		agent::FactRuntime runtime(facts, std::move(transport), meta.host_id(), path.string(), 16 << 20, {},
		                           deps);
		auto b = wait();
		runtime.observe(b);
		runtime.finish();
		std::jthread sender([&](std::stop_token token) {
			std::stop_callback cancel(token, [&] { stop.request_stop(); });
			runtime.ship(stop.get_token());
		});
		EXPECT_TRUE(testing::wait_for([&] { return stop.stop_requested(); }));
		sender.request_stop();
		sender.join();
		ASSERT_EQ(remote->delivered.size(), 1u);
		EXPECT_FALSE(remote->delivered.contains("recovered"));
	}
	spool::Spool retained(wal.string(), 16 << 20);
	ASSERT_TRUE(retained.peek());
	v1::FactBatch old;
	ASSERT_TRUE(old.ParseFromString(retained.peek()->data));
	EXPECT_EQ(old.batch_id(), "recovered");
}

TEST_F(Forward, LocalSealDoesNotAcknowledgeRemoteWal) {
	ForwardArchive mirror(opts, facts, meta.host_id(), "test", true, deps);
	auto destination = std::make_unique<Destination>();
	auto* remote = destination.get();
	agent::FactRuntime runtime(facts, std::move(destination), meta.host_id(), (dir / "remote").string(), 16 << 20,
	                           {}, deps, &mirror);
	auto b = wait();
	runtime.observe(b);
	etrace::v1::Batch profile;
	wire::to_proto(b, profile);
	mirror.offer(Payload::profile, b.id, profile.SerializeAsString());
	v1::PlanOutcome outcome;
	outcome.set_plan_id("plan1");
	outcome.set_job_id(facts.job_id);
	outcome.set_host(meta.host_id());
	outcome.set_state("APPLIED");
	mirror.offer(Payload::outcome, outcome.plan_id(), outcome.SerializeAsString());
	runtime.finish();
	ASSERT_GT(runtime.spool_bytes(), 0u);
	ASSERT_TRUE(testing::wait_for([&] { return mirror.stats().published != 0; }));
	EXPECT_GT(runtime.spool_bytes(), 0u);
	EXPECT_TRUE(remote->delivered.empty());
	runtime.drain({});
	EXPECT_EQ(runtime.spool_bytes(), 0u);
	EXPECT_FALSE(remote->delivered.empty());
	mirror.close();
	EXPECT_EQ(mirror.stats().lost, 0u);
	EXPECT_EQ(mirror.stats().queued_bytes, 0u);
	unsigned profiles = 0, batches = 0, outcomes = 0;
	for (const auto& item : fs::directory_iterator(opts.history.state_dir / "incidents")) {
		recorder::ArchiveReader reader(item.path());
		EXPECT_EQ(reader.metadata().effective_policy(), "archive_and_forward;plan_owner=remote");
		for (const auto& frame : reader.index().frames()) {
			if (frame.kind() == pb::BATCH) {
				++profiles;
				EXPECT_EQ(frame.batch_or_object_id(), b.id);
			}
			if (frame.kind() == pb::PLAN_JOURNAL)
				++outcomes;
			if (frame.kind() == pb::FACT_BATCH) {
				++batches;
				EXPECT_EQ(reader.read(frame.ordinal()),
				          remote->delivered.at(frame.batch_or_object_id()));
			}
		}
	}
	EXPECT_EQ(profiles, 1u);
	EXPECT_EQ(outcomes, 1u);
	EXPECT_EQ(batches, remote->delivered.size());
}

TEST_F(Forward, ArchiveBackpressureCannotSuppressRemoteDelivery) {
	opts.queue_bytes = 1 << 20;
	opts.history.write_bytes_per_second = 1;
	ForwardArchive mirror(opts, facts, meta.host_id(), "test", true, deps);
	mirror.offer(Payload::profile, "oversize", std::string(opts.queue_bytes, 'x'));
	EXPECT_EQ(mirror.stats().lost, 1u);
	mirror.offer(Payload::profile, "first", batch("first"));
	ASSERT_TRUE(testing::wait_for([&] { return mirror.stats().archived == 1; }));
	auto destination = std::make_unique<Destination>();
	auto* remote = destination.get();
	agent::FactRuntime runtime(facts, std::move(destination), meta.host_id(), (dir / "remote").string(), 16 << 20,
	                           {}, deps, &mirror);
	auto b = wait();
	runtime.observe(b);
	runtime.finish();
	runtime.drain({});
	ASSERT_TRUE(testing::wait_for([&] { return mirror.stats().failures != 0; }));
	EXPECT_FALSE(remote->delivered.empty());
	EXPECT_EQ(runtime.spool_bytes(), 0u);
	mirror.close();
	EXPECT_GE(mirror.stats().lost, 2u);
	EXPECT_TRUE(fs::exists(opts.history.state_dir / ".forward-active"));
	mirror.offer(Payload::profile, "closed", batch("closed"));
	EXPECT_EQ(mirror.stats().queued_bytes, 0u);
}
}  // namespace
}  // namespace etrace::capture
