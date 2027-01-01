#include <gtest/gtest.h>

#include <unistd.h>

#include <sstream>
#include <thread>

#include "agent/delivery/flow_control.h"
#include "agent/policy/capture.h"
#include "agent/policy/node_budget.h"
#include "agent/source/offcpu/bpf/rate_limit.h"
#include "app/doctor.h"
#include "app/record.h"
#include "app/snapshot.h"
#include "capture/control.h"
#include "capture/session.h"
#include "model/offcpu_evidence.h"
#include "recorder_fixture.h"
#include "wire/wire.h"

namespace etrace::capture {
namespace {
using namespace std::chrono;
using json = nlohmann::json;
namespace v1 = causality::v1;

class LocalCapture : public recorder::test::RecorderFixture {
public:
	LocalConfig cfg;
	std::string yaml;
	void SetUp() override {
		RecorderFixture::SetUp();
		yaml = std::format(R"(schema: etrace.local/v1
host_id: node-a
tenant: lab
state_dir: {}
control:
  socket: {}/control.sock
  allowed_uids: [{}]
causality:
  job_id: train-42.1
  target_pid: {}
  linux_events: true
  clock_mode: kernel
  events_per_second: 1500
  batch: {{max_events: 512, max_bytes: 1048576, max_delay: 250ms}}
limits:
  free_space_floor: 1
)",
		                   dir.string(), dir.string(), geteuid(), getpid());
		cfg = parse_local(yaml);
	}
};

TEST_F(LocalCapture, ExplicitLocalSchemaAndCrossFieldLimits) {
	auto profile = cfg.profile();
	EXPECT_EQ(profile.target_pid, cfg.facts.target_pid);
	EXPECT_EQ(profile.sample_percent, 5);
	EXPECT_EQ(profile.policy.max_sample_percent, 5u);
	EXPECT_EQ(profile.chain_depth, 1);
	EXPECT_EQ(profile.stack_rate + profile.trace_rate, cfg.facts.events_per_second);
	EXPECT_GT(profile.trace_rate, 0u);
	EXPECT_EQ(agent::offcpu::Options{}.trace_rate, 0u);
	EXPECT_EQ(agent::offcpu::Options{}.stack_rate, 0u);
	EXPECT_FALSE(profile.user_stacks);
	EXPECT_FALSE(profile.gpu.enabled);
	EXPECT_FALSE(profile.gpu.launches);
	EXPECT_EQ(cfg.fact_wal() + cfg.recorder.wal_bytes + (4 << 20), cfg.wal_bytes_total);
	for (auto extra : {"schema: another\n", "exporter: {driver: grpc}\n", "baseline: {gpu_launches: true}\n",
	                   "recorder: {segment_bytes: 1048576}\n", "incident: {enabled: true}\n",
	                   "recorder: {history_bytes: 8388608}\n", "recorder: {history: 0s}\n"})
		EXPECT_THROW(parse_local(yaml + extra), Error);
	cfg.facts.sdk_socket = cfg.control.socket;
	EXPECT_THROW(cfg.validate(), Error);
	std::ostringstream out, err;
	EXPECT_EQ(app::record::run({"--out", "f"}, out, err), 2);
	EXPECT_EQ(app::record::run({"--pid", "1", "--all", "--out", "f"}, out, err), 2);
	EXPECT_EQ(app::record::run({"--all", "--require-source", "linux", "--out", "f"}, out, err), 2);
	EXPECT_THROW(app::doctor::parse_flags({"--bundle", "a", "-o", "a"}, err), Error);
	EXPECT_EQ(app::doctor::parse_flags({"--bundle", "b"}, err).bundle, "b");
}

TEST_F(LocalCapture, ArchivedSourceGapKeepsDeliveryCountButBlocksContinuity) {
	recorder::ArchiveWriter writer(path, meta);
	RecordLedger ledger(writer);
	v1::FactBatch facts;
	facts.set_batch_id("gap");
	auto* event = facts.add_events();
	event->set_job_id(meta.job_id());
	event->set_host_id(meta.host_id());
	event->set_provider("etrace-agent");
	event->mutable_id()->set_source_instance("delivery");
	event->mutable_id()->set_sequence(1);
	auto* gap = event->mutable_gap();
	gap->set_first_missing(1);
	gap->set_last_missing(4849);
	gap->set_reason("gpu_identity_incomplete");
	ledger.append(pb::FACT_BATCH, facts.SerializeAsString(), "gap", "facts");
	ledger.seal(0, 0);
	writer.finish();
	recorder::ArchiveReader reader(path);
	pb::CoverageLedger result;
	for (const auto& frame : reader.index().frames())
		if (frame.kind() == pb::COVERAGE_LEDGER)
			ASSERT_TRUE(result.ParseFromString(reader.read(frame.ordinal())));
	ASSERT_EQ(result.streams_size(), 1);
	EXPECT_EQ(result.streams(0).lost(), 0u);
	EXPECT_FALSE(result.streams(0).continuous());
	EXPECT_NE(std::ranges::find(result.gaps(), "gpu_identity_incomplete"), result.gaps().end());
	EXPECT_EQ(std::ranges::find(result.gaps(), "fact_delivery_loss"), result.gaps().end());
}

TEST_F(LocalCapture, RecordLedgerDoesNotCountAHeartbeatAsSourceCoverage) {
	meta.set_interrupted(true);
	meta.add_expected_sources("offcpu");
	meta.add_expected_sources("sdk");
	meta.add_expected_sources("etrace-linux");
	recorder::ArchiveWriter writer(path, meta);
	RecordLedger ledger(writer);
	ledger.append(pb::BATCH, batch("one"), "one", "profile");
	v1::FactBatch heartbeat;
	heartbeat.set_batch_id("heartbeat");
	auto* capability = heartbeat.add_events();
	capability->set_provider("etrace-linux");
	capability->set_job_id(meta.job_id());
	capability->set_host_id(meta.host_id());
	capability->mutable_id()->set_source_instance("linux");
	capability->mutable_id()->set_sequence(1);
	capability->mutable_capabilities();
	ledger.append(pb::FACT_BATCH, heartbeat.SerializeAsString(), "heartbeat", "facts");
	ledger.append(pb::BATCH, batch("two"), "two", "profile");
	ledger.seal(1, 3);
	writer.finish();
	recorder::ArchiveReader reader(path);
	EXPECT_EQ(reader.metadata().missing_sources_size(), 2);
	pb::CoverageLedger result;
	for (const auto& frame : reader.index().frames()) {
		if (frame.kind() == pb::COVERAGE_LEDGER) {
			ASSERT_TRUE(result.ParseFromString(reader.read(frame.ordinal())));
		}
		if (frame.stream_id() == "profile") {
			EXPECT_EQ(frame.first_seq(), frame.batch_or_object_id() == "one" ? 1u : 2u);
			EXPECT_EQ(frame.last_seq(), frame.first_seq());
			EXPECT_GT(frame.received_end_ns(), 0);
		}
	}
	ASSERT_EQ(result.streams_size(), 2);
	EXPECT_EQ(result.archived(), 3u);
	EXPECT_EQ(result.persisted(), 3u);
	EXPECT_EQ(result.exported(), 0u);
	EXPECT_TRUE(result.interrupted());
	for (const auto& stream : result.streams()) {
		EXPECT_EQ(stream.session_id(), meta.session_id());
		EXPECT_EQ(stream.first_seq(), 1u);
		EXPECT_EQ(stream.last_seq(), stream.stream_id() == "facts" ? 1u : 2u);
		EXPECT_EQ(stream.lost(), stream.stream_id() == "facts" ? 3u : 1u);
		EXPECT_FALSE(stream.continuous());
		EXPECT_EQ(stream.termination(), "interrupted");
	}
}

TEST_F(LocalCapture, ProfileSplitPreservesOrdinalAndOpenWaitRemainsSeparate) {
	recorder::ArchiveWriter writer(path, meta);
	BatchTap tap([&](auto kind, auto payload, const auto& id,
	                 const auto& stream) { writer.append(kind, payload, id, stream); },
	             1024);
	model::Batch b;
	b.resource = {"node-a", "session", "test", {}};
	b.id = "original";
	b.evidence_job = meta.job_id();
	b.window_start = now() - 1s;
	b.window_end = b.window_start + 100ms;
	model::OffCPUEvent e;
	e.task.pid = getpid();
	e.task.tid = getpid();
	e.reason = model::OffCPUReason::blocked;
	e.start = b.window_start;
	e.end = b.window_end;
	e.stack.push_back({.function = std::string(100, 'a')});
	b.events.resize(30, e);
	for (size_t i = 0; i < b.events.size(); ++i)
		b.events[i].evidence_id = model::offcpu_evidence_id(b, b.evidence_job, i);
	b.events[12].stack[0].function = std::string(4096, 'x');
	tap.write_batch(b);
	tap.open_waits({.start = b.window_start, .end = b.window_end, .blocked = {e}}, b.resource);
	writer.finish();
	EXPECT_EQ(tap.lost(), 1u);
	recorder::ArchiveReader reader(path);
	size_t events = 0, open = 0;
	for (const auto& frame : reader.index().frames()) {
		if (frame.kind() == pb::BATCH) {
			etrace::v1::Batch part;
			ASSERT_TRUE(part.ParseFromString(reader.read(frame.ordinal())));
			auto restored = wire::from_proto(part);
			ASSERT_EQ(restored.original_batch_id, b.id);
			events += restored.events.size();
		}
		if (frame.kind() == pb::OPEN_WAIT_SNAPSHOT) {
			++open;
			pb::OpenWaitSnapshot snapshot;
			ASSERT_TRUE(snapshot.ParseFromString(reader.read(frame.ordinal())));
			EXPECT_TRUE(snapshot.open_wait());
			EXPECT_EQ(snapshot.lower_bound_ns(), 100000000u);
		}
	}
	EXPECT_EQ(events, 29u);
	EXPECT_EQ(open, 1u);
}

TEST_F(LocalCapture, SnapshotPreservesTriggerEvenWhenLongerWaitsExist) {
	meta.set_target(R"({"source_instance":"linux","sequence":"1"})");
	recorder::ArchiveWriter writer(path, meta);
	v1::FactBatch input;
	input.set_batch_id("times");
	for (unsigned i = 1; i <= 5; ++i) {
		auto& e = *input.add_events();
		e.set_schema_version(1);
		e.set_job_id(meta.job_id());
		e.set_host_id(meta.host_id());
		e.set_provider("etrace.offcpu");
		e.mutable_id()->set_source_instance("linux");
		e.mutable_id()->set_sequence(i);
		auto stamp = [](auto* t, int64_t ns) {
			t->set_domain("unix");
			t->set_raw_ns(ns);
			t->set_normalized_ns(ns);
			t->set_uncertainty_ns(0);
			t->set_calibration_epoch(1);
		};
		stamp(e.mutable_stamp(), 100000000);
		stamp(e.mutable_observation()->mutable_end(), 100000000 + i * 1000000);
		e.mutable_observation()->set_kind(v1::ObservedInterval::OFF_CPU_BLOCKED);
		e.mutable_observation()->set_evidence_ref(std::string(64, 'a'));
	}
	seal_windows(writer, {input}, false);
	writer.finish();
	recorder::ArchiveReader reader(path);
	ASSERT_EQ(reader.metadata().window_ids_size(), 1);
	for (const auto& entry : reader.index().frames()) {
		if (entry.kind() != pb::WINDOW_INPUT)
			continue;
		v1::WindowInput window;
		ASSERT_TRUE(window.ParseFromString(reader.read(entry.ordinal())));
		EXPECT_EQ(window.target().sequence(), 1u);
	}
}

TEST_F(LocalCapture, ProfileBarrierCompletesEmptyIntervalsAndStopsPromptly) {
	struct EmptySource : agent::Source {
		std::atomic<unsigned> calls = 0;
		std::string name() const override { return "empty"; }
		void start() override {}
		void collect(model::Batch&) override { ++calls; }
		void close() override {}
	} source;
	agent::ProcessorChain processors;
	BatchTap tap([](auto, auto, const auto&, const auto&) { FAIL() << "unexpected empty batch write"; }, 1024);
	doctor::CollectionBarrier barrier;
	doctor::Session session{source, processors, tap, {}};
	session.interval = 60s;
	session.barrier = &barrier;
	std::jthread worker([&](std::stop_token stop) { session.run(stop, 60s); });
	EXPECT_TRUE(barrier.flush({}, steady_clock::now() + 2s));
	EXPECT_TRUE(barrier.flush({}, steady_clock::now() + 2s));
	EXPECT_EQ(source.calls.load(), 2u);
	worker.request_stop();
	worker.join();
	EXPECT_FALSE(barrier.flush(worker.get_stop_token(), steady_clock::now() + 2s));
}

TEST_F(LocalCapture, SnapshotBarrierFlushesWithoutWaitingForBaselineIntervalAndRejectsQuarantine) {
	cfg.facts.linux_events = false;
	cfg.facts.batch.max_delay = 5s;
	auto logger = log::Logger::discard();
	telemetry::Registry metrics(false);
	std::atomic<bool> reject = false;
	std::atomic<int> archived = 0;
	Append append = [&](auto, auto, const auto&, const auto&) {
		if (reject.exchange(false))
			throw recorder::Conflict("duplicate test identity");
		++archived;
	};
	agent::FactRuntime runtime(cfg.facts, local_delivery(append, cfg.frame_limit(), nullptr), meta.host_id(),
	                           (dir / "delivery").string(), cfg.fact_wal(), {}, {logger, metrics, "/proc"});
	std::jthread collect([&](std::stop_token stop) { runtime.collect(stop); });
	std::jthread deliver([&](std::stop_token stop) { runtime.ship(stop); });
	auto flush = [&] { return runtime.snapshot_barrier({}, steady_clock::now() + 2s); };
	auto first = flush();
	EXPECT_TRUE(first.facts && first.outcomes);
	ASSERT_GT(archived.load(), 0);
	auto sample = [&] {
		model::Batch b;
		b.resource = {meta.host_id(), meta.session_id(), "test", {}};
		b.id = "batch-" + random_hex(4);
		auto& event = b.events.emplace_back();
		event.task.pid = getpid();
		event.task.tid = getpid();
		event.reason = model::OffCPUReason::blocked;
		event.start = now() - 4ms;
		event.end = now();
		runtime.observe(b);
	};
	reject = true;
	sample();
	auto quarantined = flush();
	EXPECT_FALSE(quarantined.facts);
	EXPECT_GT(runtime.delivery_losses(), 0u);
	reject = false;
	const auto count = archived.load();
	sample();
	auto last = flush();
	EXPECT_TRUE(last.facts && last.outcomes);
	EXPECT_GT(archived.load(), count);
	std::stop_source cancelled;
	cancelled.request_stop();
	auto stopped = runtime.snapshot_barrier(cancelled.get_token(), steady_clock::now() + 2s);
	EXPECT_FALSE(stopped.facts || stopped.outcomes);
}

TEST_F(LocalCapture, NoRecurrenceRequiresActivatedProbeAndSettledDelivery) {
	auto run = [&](const std::string& incident, bool pending, bool revoked, bool recurred = false) {
		auto options = cfg.recorder;
		options.state_dir = dir / incident;
		recorder::History history(options, meta);
		auto trigger = [&](bool child) {
			v1::FactBatch batch;
			batch.set_batch_id(child ? "child" : "parent");
			auto& event = *batch.add_events();
			event.set_host_id(meta.host_id());
			event.set_job_id(meta.job_id());
			event.mutable_stamp()->set_normalized_ns(child ? 1200 : 100);
			event.mutable_wait()->mutable_end()->set_normalized_ns(child ? 1400 : 300);
			event.mutable_id()->set_source_instance("linux");
			event.mutable_id()->set_sequence(child ? 2 : 1);
			auto& intent = *batch.mutable_trigger();
			*intent.mutable_target() = event.id();
			intent.set_comparison("same-workload");
			if (child) {
				event.set_capture_ref("active");
				intent.set_reason("followup");
				intent.set_parent_id(incident);
				intent.set_parent_revision(1);
				intent.set_capture_ref("active");
				intent.set_fence(2);
				intent.set_policy_epoch(4);
			}
			history.append(pb::FACT_BATCH, batch.SerializeAsString(), batch.batch_id(), "facts");
		};
		trigger(false);
		auto receipt = [&](const std::string& state) {
			v1::PlanOutcome value;
			value.set_state(state);
			value.set_job_id(meta.job_id());
			value.set_host(meta.host_id());
			value.set_diagnosis_id(incident);
			value.set_revision(1);
			value.set_plan_id("active");
			value.set_started_ns(1000);
			value.set_fence(2);
			value.set_policy_epoch(4);
			if (state == "APPLIED")
				value.add_active_probes("sched_detail");
			else {
				value.set_delivery_revision(1);
				value.set_stopped_ns(2000);
				auto& source = *value.add_deliveries();
				source.set_source("sched_detail");
				source.set_pending(pending);
			}
			pb::PlanJournal journal;
			journal.set_event_kind(state);
			journal.set_plan_id(value.plan_id());
			journal.set_outcome(value.SerializeAsString());
			history.append(pb::PLAN_JOURNAL, journal.SerializeAsString(), state, "outcomes");
		};
		receipt("APPLIED");
		if (recurred)
			trigger(true);
		receipt(revoked ? "REVOKED" : "EXPIRED");
		history.pin(incident, "request", 1s, 0ms, R"({"source_instance":"linux","sequence":"1"})");
		recorder::ArchiveReader reader(history.publish(incident));
		EXPECT_EQ(history.incident_status(incident).followup, reader.followup());
		for (const auto& entry : reader.index().frames()) {
			if (entry.stream_id() != "followup")
				continue;
			pb::PlanJournal journal;
			if (journal.ParseFromString(reader.read(entry.ordinal())))
				return journal.event_kind();
		}
		return std::string{};
	};
	EXPECT_EQ(run("clean", false, false), "no_recurrence");
	EXPECT_EQ(run("pending", true, false), "recurrence_unknown");
	EXPECT_EQ(run("cancelled", false, true), "recurrence_unknown");
	EXPECT_EQ(run("observed", false, false, true), "recurrence_observed");
}

TEST_F(LocalCapture, LocalWalAndSnapshotUsePeerScopedReadOnlyFile) {
	cfg.facts.linux_events = false;
	recorder::History history(cfg.recorder, meta);
	Append append = [&](auto kind, auto data, const auto& id, const auto& stream) {
		history.append(kind, data, id, stream);
	};
	BatchTap tap(append, cfg.frame_limit());
	auto logger = log::Logger::discard();
	LocalPlanStore plans(cfg, history, logger);
	telemetry::Registry metrics(false);
	agent::FactRuntime facts(cfg.facts, local_delivery(append, cfg.frame_limit(), &plans), meta.host_id(),
	                         (dir / "delivery").string(), cfg.fact_wal(), {}, {logger, metrics, "/proc"});
	model::Batch b;
	b.resource = {meta.host_id(), meta.session_id(), "test", {}};
	b.id = "wait";
	b.window_start = now() - 1s;
	b.window_end = b.window_start + 100ms;
	auto& event = b.events.emplace_back();
	event.task.pid = getpid();
	event.task.tid = getpid();
	event.reason = model::OffCPUReason::blocked;
	event.start = b.window_start;
	event.end = b.window_end;
	facts.observe(b);
	tap.write_batch(b);
	facts.finish();
	ASSERT_GT(facts.spool_bytes(), 0u);
	facts.drain({});
	EXPECT_EQ(facts.spool_bytes(), 0u);
	EXPECT_GT(history.stats().archived, 1u);
	ControlServer control(cfg, meta, history, plans, tap, logger);
	std::jthread service([&](std::stop_token stop) { control.serve(stop, facts); });
	std::jthread publisher([&](std::stop_token stop) { control.publish(stop, facts); });
	json body = {{"version", 1}, {"op", "capabilities"}, {"request_id", "one"}};
	auto caps = request({}, cfg.control.socket, body).body;
	ASSERT_EQ(caps.at("code"), 0);
	std::ostringstream advertised, cap_errors;
	ASSERT_EQ(app::snapshot::run("capabilities", {"--socket", cfg.control.socket}, advertised, cap_errors), 0)
	        << cap_errors.str();
	auto advertised_json = json::parse(advertised.str());
	EXPECT_EQ(advertised_json.at("effective_limits").at("profile"), "baseline");
	EXPECT_TRUE(advertised_json.at("supported_features").is_array());
	EXPECT_EQ(caps, advertised_json);
	control.update({.rss_bytes = 4096, .sample_percent = 2, .cpu_cores = 0.25, .pressure = "degraded"});
	std::ostringstream health;
	ASSERT_EQ(app::snapshot::run("status", {"--socket", cfg.control.socket}, health, cap_errors), 0)
	        << cap_errors.str();
	auto measured = json::parse(health.str());
	EXPECT_EQ(measured.at("sample_percent"), 2u);
	EXPECT_EQ(measured.at("rss_bytes"), 4096u);
	EXPECT_EQ(measured.at("delivery_pressure"), "degraded");
	EXPECT_EQ(measured.at("process_cpu_cores"), 0.25);
	EXPECT_FALSE(measured.at("bpf_runtime_known").get<bool>());
	EXPECT_TRUE(measured.at("bpf_cpu_cores").is_null());
	body["op"] = "snapshot";
	body["before_ms"] = 5000;
	body["after_ms"] = 0;
	body["generation"] = meta.process_generation();
	body["job"] = meta.job_id();
	body["capture_id"] = "invalid";
	ASSERT_EQ(request({}, cfg.control.socket, body).body.at("code"), 3);
	body["capture_id"] = meta.session_id();
	body["out"] = "/tmp/path-from-untrusted-request";
	ASSERT_EQ(request({}, cfg.control.socket, body).body.at("code"), 2);
	std::ostringstream out, err;
	auto args = std::vector<std::string>{"--socket", cfg.control.socket, "--before",     "5s",  "--after",   "0s",
	                                     "--out",    path.string(),      "--request-id", "one", "--timeout", "3s"};
	ASSERT_EQ(app::snapshot::run("snapshot", args, out, err), 0) << err.str();
	EXPECT_EQ(app::snapshot::run("snapshot", args, out, err), 1);
	auto id = json::parse(out.str()).at("incident_id").get<std::string>();
	body.erase("out");
	body.erase("before_ms");
	body.erase("after_ms");
	body["op"] = "read-result";
	body["incident_id"] = id;
	auto result = request({}, cfg.control.socket, body);
	ASSERT_GE(result.file.get(), 0);
	EXPECT_EQ(::fcntl(result.file.get(), F_GETFL) & O_ACCMODE, O_RDONLY);
	recorder::ArchiveReader reader(path);
	EXPECT_EQ(reader.id(), recorder::ArchiveReader(result.file.get()).id());
	for (const auto* reason : {"profile_barrier_timeout", "facts_barrier_timeout", "outcomes_barrier_timeout"})
		EXPECT_NE(std::ranges::find(reader.metadata().gaps(), reason), reader.metadata().gaps().end());
	ASSERT_EQ(reader.metadata().window_ids_size(), 1);
	EXPECT_EQ(reader.metadata().job_id(), meta.job_id());
	ASSERT_EQ(event.evidence_id, model::offcpu_evidence_id(b, meta.job_id(), 0));
	bool linked = false;
	for (const auto& frame : reader.index().frames()) {
		if (frame.kind() != pb::FACT_BATCH)
			continue;
		v1::FactBatch batch;
		ASSERT_TRUE(batch.ParseFromString(reader.read(frame.ordinal())));
		for (const auto& e : batch.events())
			linked |= e.observation().evidence_ref() == event.evidence_id;
	}
	EXPECT_TRUE(linked);
	body["op"] = "get-status";
	auto completed = request({}, cfg.control.socket, body);
	EXPECT_EQ(completed.body.at("state"), "published");
	EXPECT_LT(completed.file.get(), 0);
	body["revision"] = 2;
	EXPECT_EQ(request({}, cfg.control.socket, body).body.at("code"), 2);
	auto start = std::vector<std::string>{"--socket",  cfg.control.socket,    "--ttl", "10s", "--request-id",
	                                      "start-one", "--events-per-second", "1500"};
	for (auto op : {"read-result", "read-index"}) {
		body["op"] = op;
		auto unavailable = request({}, cfg.control.socket, body);
		EXPECT_EQ(unavailable.body.at("code"), 2);
		EXPECT_LT(unavailable.file.get(), 0);
	}
	std::ostringstream pending;
	std::ostringstream rejected;
	EXPECT_EQ(app::snapshot::run("start-capture", start, pending, rejected), 4);
	EXPECT_EQ(history.stats().pins, 0u);
	control.update({.pressure = "normal"});
	ASSERT_EQ(app::snapshot::run("start-capture", start, pending, err), 0) << err.str();
	const auto begun = json::parse(pending.str());
	EXPECT_EQ(begun.at("generation"), meta.process_generation());
	EXPECT_EQ(begun.at("state"), "pending");
	auto pin = begun.at("incident_id").get<std::string>();
	std::ostringstream duplicate;
	ASSERT_EQ(app::snapshot::run("start-capture", start, duplicate, err), 0) << err.str();
	EXPECT_EQ(json::parse(duplicate.str()).at("incident_id"), pin);
	EXPECT_EQ(history.stats().pins, 1u);
	start.back() = "1499";
	EXPECT_EQ(app::snapshot::run("start-capture", start, duplicate, err), 3);
	start.back() = "1501";
	EXPECT_EQ(app::snapshot::run("start-capture", start, duplicate, err), 2);
	for (int n = 0; n < 2; ++n)
		EXPECT_EQ(
		        app::snapshot::run("cancel", {"--socket", cfg.control.socket, "--incident-id", pin}, out, err),
		        0);
	EXPECT_EQ(history.stats().pins, 0u);
}

TEST(LocalCaptureTiming, MergePreservesBothExtremesAndClampsNegativeDurations) {
	CaptureStageTiming timing;
	timing.merge(CaptureStageTiming::sample(-1ns));
	EXPECT_EQ(timing.sum_ns, 0u);
	EXPECT_EQ(timing.max_ns, 0u);
	auto group = CaptureStageTiming::sample(17ns);
	group.merge(CaptureStageTiming::sample(7ns));
	timing.merge(group);
	EXPECT_EQ(timing.count, 3u);
	EXPECT_EQ(timing.sum_ns, 24u);
	EXPECT_EQ(timing.max_ns, 17u);
	timing.merge(CaptureStageTiming::sample(19ns));
	EXPECT_EQ(timing.max_ns, 19u);
}

TEST_F(LocalCapture, AutomaticPinLatencyIncludesMaximumAcrossControlPaths) {
	cfg.facts.linux_events = false;
	cfg.facts.trigger_wait_ns = 1000;
	cfg.facts.auto_followups = false;
	cfg.incident.enabled = true;
	cfg.incident.min_free_bytes = 1;
	cfg.incident.after = 1s;
	recorder::History history(cfg.recorder, meta);
	auto logger = log::Logger::discard();
	LocalPlanStore plans(cfg, history, logger, meta);
	agent::policy::Capture capture(cfg.facts.trigger_wait_ns, 0, false);
	agent::policy::HistoryRing ring(8);
	v1::FactBatch batch;
	batch.set_batch_id("latency");
	auto& event = *batch.add_events();
	event.set_provider("etrace-linux");
	event.set_host_id(cfg.host_id);
	event.set_job_id(cfg.facts.job_id);
	event.set_workload_class("train");
	event.mutable_id()->set_source_instance("linux");
	event.mutable_id()->set_sequence(1);
	const auto stamp = unix_nano(now()) - 1000000;
	event.mutable_stamp()->set_domain("unix");
	event.mutable_stamp()->set_raw_ns(stamp);
	event.mutable_stamp()->set_normalized_ns(stamp);
	event.mutable_stamp()->set_calibration_epoch(1);
	auto& end = *event.mutable_wait()->mutable_end();
	end = event.stamp();
	end.set_raw_ns(stamp + 2000);
	end.set_normalized_ns(stamp + 2000);
	ASSERT_TRUE(capture.detect(batch, ring, stamp + 3000));
	plans.committed(batch);
	plans.committed(batch);
	ASSERT_EQ(plans.triggered(), 1u);
	ASSERT_EQ(plans.coalesced(), 1u);

	Append append = [&](auto kind, auto data, const auto& id, const auto& stream) {
		history.append(kind, data, id, stream);
	};
	BatchTap tap(append, cfg.frame_limit());
	telemetry::Registry metrics(false);
	agent::FactRuntime facts(cfg.facts, local_delivery(append, cfg.frame_limit(), &plans), meta.host_id(),
	                         (dir / "delivery").string(), cfg.fact_wal(), {}, {logger, metrics, "/proc"});
	ControlServer control(cfg, meta, history, plans, tap, logger);
	std::jthread service([&](std::stop_token stop) { control.serve(stop, facts); });
	auto timing = [&] {
		std::ostringstream output, errors;
		EXPECT_EQ(app::snapshot::run("status", {"--socket", cfg.control.socket}, output, errors), 0)
		        << errors.str();
		return json::parse(output.str()).at("etrace_local_capture_seconds").at("trigger_to_pin");
	};
	const auto automatic = timing();
	ASSERT_EQ(automatic.at("count"), 1u);
	const double seconds = automatic.at("sum_seconds");
	ASSERT_GT(seconds, 0.0);
	EXPECT_EQ(automatic.at("max_seconds"), seconds);
	control.record_capture_stage("trigger_to_pin", 1ns);
	const auto combined = timing();
	EXPECT_EQ(combined.at("count"), 2u);
	EXPECT_DOUBLE_EQ(combined.at("sum_seconds").get<double>(), seconds + 1e-9);
	EXPECT_EQ(combined.at("max_seconds"), seconds);
}

TEST_F(LocalCapture, ExposesStageLatenciesSolverBytesAndSeparatedVerdictsWithoutHighCardinalityLabels) {
	cfg.facts.linux_events = false;
	recorder::History history(cfg.recorder, meta);
	Append append = [&](auto kind, auto data, const auto& id, const auto& stream) {
		history.append(kind, data, id, stream);
	};
	BatchTap tap(append, cfg.frame_limit());
	auto logger = log::Logger::discard();
	LocalPlanStore plans(cfg, history, logger);
	telemetry::Registry metrics(false);
	agent::FactRuntime facts(cfg.facts, local_delivery(append, cfg.frame_limit(), &plans), meta.host_id(),
	                         (dir / "delivery-metrics").string(), cfg.fact_wal(), {}, {logger, metrics, "/proc"});

	model::Batch profile_batch;
	profile_batch.resource = {meta.host_id(), meta.session_id(), "test", {}};
	profile_batch.id = "prof-1";
	profile_batch.window_start = now() - 1s;
	profile_batch.window_end = profile_batch.window_start + 50ms;
	auto& pe = profile_batch.events.emplace_back();
	pe.task.pid = getpid();
	pe.task.tid = getpid();
	pe.reason = model::OffCPUReason::blocked;
	pe.start = profile_batch.window_start;
	pe.end = profile_batch.window_end;
	tap.write_batch(profile_batch);

	ControlServer control(cfg, meta, history, plans, tap, logger, &metrics);
	std::jthread service([&](std::stop_token stop) { control.serve(stop, facts); });
	std::jthread publisher([&](std::stop_token stop) { control.publish(stop, facts); });

	std::ostringstream out1, err1;
	const auto snap1 = dir / "prof.etrace";
	ASSERT_EQ(app::snapshot::run("snapshot",
	                             {"--socket", cfg.control.socket, "--before", "5s", "--after", "0s", "--out",
	                              snap1.string(), "--request-id", "prof-only", "--timeout", "3s"},
	                             out1, err1),
	          0)
	        << err1.str();

	facts.observe(profile_batch);
	facts.finish();
	facts.drain({});
	control.record_capture_stage("plan_to_active", 25ms);

	std::ostringstream out2, err2;
	const auto snap2 = dir / "with-window.etrace";
	ASSERT_EQ(app::snapshot::run("snapshot",
	                             {"--socket", cfg.control.socket, "--before", "5s", "--after", "0s", "--out",
	                              snap2.string(), "--request-id", "with-window", "--timeout", "3s"},
	                             out2, err2),
	          0)
	        << err2.str();

	std::ostringstream status_raw, status_err;
	ASSERT_EQ(app::snapshot::run("status", {"--socket", cfg.control.socket}, status_raw, status_err), 0)
	        << status_err.str();
	const auto st = json::parse(status_raw.str());

	const auto& cap_total = st.at("etrace_local_capture_total");
	for (const char* key :
	     {"triggered", "rejected", "coalesced", "published", "no_recurrence", "withdrawn", "failed"}) {
		EXPECT_TRUE(cap_total.contains(key)) << key;
	}
	EXPECT_EQ(cap_total.at("published").get<uint64_t>(), 2u);

	const auto& stages = st.at("etrace_local_capture_seconds");
	EXPECT_GE(stages.at("trigger_to_pin").at("count").get<uint64_t>(), 2u);
	EXPECT_EQ(stages.at("plan_to_active").at("count").get<uint64_t>(), 1u);
	EXPECT_EQ(stages.at("plan_to_active").at("max_seconds"), 0.025);
	EXPECT_GE(stages.at("freeze_to_visible").at("count").get<uint64_t>(), 2u);
	EXPECT_GE(stages.at("replay").at("count").get<uint64_t>(), 1u);

	const auto& solver_bytes = st.at("etrace_local_solver_bytes");
	EXPECT_GT(solver_bytes.at("read").get<uint64_t>(), 0u);
	EXPECT_GT(solver_bytes.at("decoded").get<uint64_t>(), 0u);
	EXPECT_GT(solver_bytes.at("result").get<uint64_t>(), 0u);
	EXPECT_TRUE(solver_bytes.contains("context"));

	const auto& verdicts = st.at("etrace_local_result_total");
	EXPECT_EQ(verdicts.at("profile_only").get<uint64_t>(), 1u);
	EXPECT_EQ(verdicts.at("COMPLETE").get<uint64_t>() + verdicts.at("PARTIAL").get<uint64_t>(), 1u);
	EXPECT_EQ(verdicts.at("FAILED").get<uint64_t>(), 0u);

	const auto prom = metrics.text();
	EXPECT_NE(prom.find("etrace_local_capture_seconds"), std::string::npos);
	EXPECT_NE(prom.find("etrace_local_solver_bytes"), std::string::npos);
	EXPECT_NE(prom.find("etrace_local_result_total"), std::string::npos);
	EXPECT_EQ(prom.find("incident_id="), std::string::npos);
	EXPECT_EQ(prom.find("job=\"" + meta.job_id() + "\""), std::string::npos);
}

TEST(LocalBudget, BpfStackAndTraceAdmissionHasIndependentBoundedBursts) {
	__u64 ordinary = 0, trace = 0;
	constexpr __u64 epoch = 10000000000ULL;
	for (size_t i = 0; i < 10; ++i)
		ASSERT_TRUE(offcpu_admit(&ordinary, epoch, 100));
	EXPECT_FALSE(offcpu_admit(&ordinary, epoch, 100));
	EXPECT_TRUE(offcpu_admit(&trace, epoch, 1));
	EXPECT_FALSE(offcpu_admit(&trace, epoch + 999999999, 1));
	EXPECT_TRUE(offcpu_admit(&trace, epoch + 1000000000, 1));
	EXPECT_TRUE(offcpu_admit(&ordinary, epoch + 10000000, 100));
	EXPECT_FALSE(offcpu_admit(&ordinary, epoch + 10000000, 100));
	EXPECT_FALSE(offcpu_admit(&ordinary, UINT64_MAX, 100));
	for (size_t i = 0; i < 1000; ++i)
		EXPECT_TRUE(offcpu_admit(&ordinary, epoch, 0));
}

TEST(LocalBudget, BpfBudgetCannotBeMultipliedByCpuCount) {
	__u64 shared = 0;
	std::atomic<unsigned> admitted = 0;
	std::vector<std::jthread> workers;
	for (int i = 0; i < 8; ++i)
		workers.emplace_back([&] {
			for (int n = 0; n < 500; ++n)
				if (offcpu_admit(&shared, 1000000000, 1000))
					++admitted;
		});
	workers.clear();
	EXPECT_EQ(admitted.load(), 100u);
}

TEST(LocalBudget, ProfileBackpressureDoesNotTerminateRollingCapture) {
	model::Batch batch;
	batch.resource = {"node-a", "session", "test", {}};
	batch.id = "pressure";
	batch.window_start = now();
	batch.window_end = batch.window_start + 1s;
	size_t persisted = 0;
	bool overloaded = true;
	Append append = [&](auto, auto, const auto&, const auto&) {
		if (overloaded)
			throw recorder::ArchiveLimit("write budget exhausted");
		++persisted;
	};
	BatchTap required(append, 1024);
	BatchTap rolling(append, 1024, nullptr, ProfileMode::best_effort);
	EXPECT_THROW(required.write_batch(batch), recorder::ArchiveLimit);
	rolling.write_batch(batch);
	EXPECT_EQ(rolling.lost(), 1u);
	EXPECT_EQ(persisted, 0u);
	overloaded = false;
	rolling.write_batch(batch);
	EXPECT_EQ(rolling.summary().batches, 2u);
	rolling.defer_profile(true);
	rolling.write_batch(batch);
	EXPECT_EQ(persisted, 1u);
	rolling.defer_profile(false);
	rolling.write_batch(batch);
	EXPECT_EQ(persisted, 2u);
	EXPECT_EQ(rolling.lost(), 2u);
}

TEST(LocalBudget, SharedResourcesCountOnceAndGenerationsFenceReleases) {
	agent::policy::NodeBudget budget({100, 100, 100, 100, 100, 100}, {10, 10, 10, 10, 10, 10});
	auto first = budget.acquire("a", {20}, "source", {.map_bytes = 40});
	auto second = budget.acquire("b", {20}, "source", {.map_bytes = 50});
	EXPECT_EQ(budget.committed().map_bytes, 60u);
	EXPECT_EQ(budget.committed().events_per_second, 50u);
	budget.observe({85});
	EXPECT_THROW(static_cast<void>(budget.acquire("c", {6})), Error);
	EXPECT_FALSE(budget.release("b", first));
	EXPECT_TRUE(budget.release("a", first));
	EXPECT_TRUE(budget.release("b", second));
	EXPECT_FALSE(budget.release("a", first));
}

TEST(LocalBudget, RecoveryRequiresHealthyCooldownAndEmergencyLatches) {
	using namespace agent::delivery;
	FlowControl flow(20s);
	auto t = steady_clock::now();
	EXPECT_EQ(flow.update(t, .72, false, false), Pressure::throttle);
	EXPECT_EQ(flow.update(t + 1s, .82, false, false), Pressure::throttle);
	EXPECT_EQ(flow.update(t + 11s, .82, false, false), Pressure::degraded);
	EXPECT_EQ(flow.update(t + 12s, .3, false, false), Pressure::degraded);
	EXPECT_EQ(flow.update(t + 32s, .3, false, false), Pressure::throttle);
	EXPECT_EQ(flow.update(t + 52s, .3, false, false), Pressure::normal);
	EXPECT_EQ(flow.update(t + 53s, .1, false, true), Pressure::protected_stop);
	EXPECT_EQ(flow.update(t + 90s, .1, false, false), Pressure::protected_stop);
}

TEST(LocalPlan, UncommittedTriggerDoesNotConsumeCooldown) {
	agent::policy::Capture capture(1000, 0, false);
	agent::policy::HistoryRing history(8);
	v1::FactBatch b;
	auto& e = *b.add_events();
	e.set_provider("etrace-linux");
	e.mutable_id()->set_source_instance("linux");
	e.mutable_id()->set_sequence(1);
	const auto start = unix_nano(now());
	e.mutable_stamp()->set_domain("unix");
	e.mutable_stamp()->set_raw_ns(start);
	e.mutable_stamp()->set_calibration_epoch(1);
	e.mutable_stamp()->set_normalized_ns(start);
	*e.mutable_wait()->mutable_end() = e.stamp();
	e.mutable_wait()->mutable_end()->set_raw_ns(start + 2000);
	e.mutable_wait()->mutable_end()->set_normalized_ns(start + 2000);
	auto first = capture.prepare(b, history, start + 3000);
	ASSERT_TRUE(first);
	b.clear_trigger();
	auto next = capture.prepare(b, history, start + 4000);
	ASSERT_TRUE(next);
	capture.commit(*next);
	b.clear_trigger();
	EXPECT_FALSE(capture.prepare(b, history, start + 5000));
}
}  // namespace
}  // namespace etrace::capture
