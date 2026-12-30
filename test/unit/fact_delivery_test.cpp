#include <gtest/gtest.h>

#include <future>
#include <set>
#include <thread>

#include <unistd.h>
#include "agent/source/fact_pipeline.h"
#include "agent/source/process_scope.h"
#include "app/agent.h"
#include "core/causality/ingest.h"
#include "graph_worker/lease.h"

namespace etrace {
namespace {

causality::v1::Event wait_event(std::string src, uint64_t raw) {
	causality::v1::Event e;
	e.set_schema_version(1);
	e.set_provider("sched");
	e.mutable_id()->set_source_instance(std::move(src));
	e.mutable_stamp()->set_domain("monotonic");
	e.mutable_stamp()->set_raw_ns(raw);
	auto* interval = e.mutable_observation();
	interval->set_kind(causality::v1::ObservedInterval::OFF_CPU_BLOCKED);
	interval->mutable_end()->set_domain("monotonic");
	interval->mutable_end()->set_raw_ns(raw + 8);
	return e;
}

TEST(FactDelivery, CalibratesBothEndpointsAndFlushesTail) {
	agent::FactPipeline p({.host_id = "node", .job_id = "job"});
	p.add_clock_sample("monotonic", {1000, 2000});
	ASSERT_TRUE(p.emit(wait_event("cpu", 1040)).ok());
	EXPECT_TRUE(p.drain_batches(2060).empty());
	ASSERT_TRUE(p.flush({}).ok());
	auto out = p.drain_batches(2060);
	ASSERT_EQ(out.size(), 1u);
	const auto& e = out.front().events(0);
	EXPECT_TRUE(causality::valid(e));
	EXPECT_EQ(e.stamp().normalized_ns(), 2040);
	EXPECT_EQ(e.observation().end().normalized_ns(), 2048);
	EXPECT_EQ(e.id().sequence(), 1u);
	EXPECT_TRUE(p.drain_batches(2060).empty());
}

TEST(FactDelivery, BatchWakeRespectsWatermarkFlushAndCancellation) {
	agent::FactPipeline pipeline({.host_id = "node", .job_id = "job", .max_batch_events = 2});
	EXPECT_TRUE(pipeline.emit(wait_event("cpu", 10)).ok());
	EXPECT_FALSE(pipeline.wait_for_batch({}, 0ns));
	EXPECT_TRUE(pipeline.emit(wait_event("cpu", 20)).ok());
	EXPECT_TRUE(pipeline.wait_for_batch({}, 0ns));
	EXPECT_TRUE(pipeline.drain_batches(100).empty());
	EXPECT_FALSE(pipeline.wait_for_batch({}, 0ns));
	EXPECT_TRUE(pipeline.flush({}).ok());
	EXPECT_TRUE(pipeline.wait_for_batch({}, 0ns));
	auto batches = pipeline.drain_batches(100);
	ASSERT_EQ(batches.size(), 1u);
	EXPECT_EQ(batches.front().events_size(), 2);
	std::stop_source cancel;
	auto waiter = std::async(std::launch::async, [&] { return pipeline.wait_for_batch(cancel.get_token(), 5s); });
	cancel.request_stop();
	ASSERT_EQ(waiter.wait_for(1s), std::future_status::ready);
	EXPECT_FALSE(waiter.get());
}

TEST(FactDelivery, ByteThresholdWakesOneConsumerAndBatchBudgetIsEnforced) {
	agent::FactPipeline pipeline(
	        {.host_id = "node", .job_id = "job", .reorder_window_ns = 0, .max_batch_bytes = 70000});
	auto waiter = std::async(std::launch::async, [&] { return pipeline.wait_for_batch({}, 3s); });
	for (int i = 0; i < 2; ++i) {
		auto event = wait_event("large", i + 1);
		event.mutable_transition()->set_reason(std::string(40000, 'x'));
		ASSERT_TRUE(pipeline.emit(std::move(event)).ok());
	}
	ASSERT_EQ(waiter.wait_for(1s), std::future_status::ready);
	EXPECT_TRUE(waiter.get());
	auto batches = pipeline.drain_batches(100);
	ASSERT_EQ(batches.size(), 2u);
	for (const auto& batch : batches)
		EXPECT_LE(batch.ByteSizeLong(), 70000u);
	EXPECT_FALSE(pipeline.wait_for_batch({}, 1ms));
}

TEST(FactDelivery, BatchPolicyValidatesBothAgentModes) {
	const auto opts = config::parse<agent::FactOptions>(
	        "job_id: job\nbatch: {max_events: 128, max_bytes: 131072, max_delay: 20ms}");
	EXPECT_EQ(opts.batch.max_events, 128u);
	EXPECT_EQ(opts.batch.max_bytes, 131072u);
	EXPECT_EQ(opts.batch.max_delay, 20ms);
	EXPECT_THROW(config::parse<agent::FactOptions>("job_id: job\nbatch: {max_events: 4097}"), Error);
	EXPECT_THROW(config::parse<agent::FactOptions>("job_id: job\nbatch: {max_bytes: 65536}"), Error);
	EXPECT_THROW(config::parse<agent::FactOptions>("job_id: job\nbatch: {max_delay: 0ms}"), Error);
	EXPECT_THROW(config::parse<agent::ControlConfig>("batch: {max_delay: 10s}"), Error);
}

TEST(FactDelivery, TriggerReserveCannotWrapOrExceedTransportLimit) {
	agent::FactOptions opts{.job_id = "job", .trigger_p99_ns = 1000};
	EXPECT_THROW(opts.batch_bytes(1), Error);
	EXPECT_THROW(opts.batch_bytes(-1), Error);
	EXPECT_THROW(opts.batch_bytes(65536 + 32768), Error);
	EXPECT_EQ(opts.batch_bytes(131072), 131072u - 32768u);
	opts.batch.max_bytes = 70000;
	EXPECT_EQ(opts.batch_bytes(131072), 70000u);
}

TEST(FactDelivery, RejectsOtherJobAndNeverCombinesGapsFromDifferentSources) {
	agent::FactPipeline p({.host_id = "node",
	                       .job_id = "job",
	                       .reorder_window_ns = 0,
	                       .max_buffered_events = 1,
	                       .max_batch_events = 1});
	auto foreign = wait_event("cpu", 10);
	foreign.set_job_id("elsewhere");
	EXPECT_FALSE(p.emit(foreign).ok());
	EXPECT_TRUE(p.emit(wait_event("cpu", 10)).ok());
	EXPECT_FALSE(p.emit(wait_event("cpu", 20)).ok());
	EXPECT_FALSE(p.emit(wait_event("io", 21)).ok());
	auto out = p.drain_batches(30);
	std::map<std::string, uint64_t> gaps;
	for (const auto& batch : out) {
		ASSERT_EQ(batch.events_size(), 1);
		const auto& e = batch.events(0);
		EXPECT_TRUE(causality::valid(e));
		if (e.has_gap())
			gaps.emplace(e.id().source_instance(), e.gap().first_missing());
	}
	EXPECT_EQ(gaps["cpu"], 2u);
	EXPECT_EQ(gaps["io"], 1u);
}

TEST(FactDelivery, HostThreadScopeRejectsReusedGenerations) {
	auto pid = std::to_string(::getpid());
	const auto birth = agent::birth_ns("/proc/self");
	ASSERT_NE(birth, 0u);
	auto event = wait_event("thread", 1);
	event.set_host_id("node");
	auto& actor = *event.mutable_actor();
	actor.set_kind("thread");
	actor.set_scope("node");
	actor.set_opaque_id(pid + ":" + pid);
	actor.set_generation(birth);
	agent::HostScopes scopes("/proc");
	ASSERT_TRUE(scopes.bind(event));
	EXPECT_EQ(event.execution_scope().host_tgid(), static_cast<uint32_t>(::getpid()));
	EXPECT_EQ(event.execution_scope().owner().generation(), birth);
	event.clear_execution_scope();
	actor.set_generation(birth + 1);
	EXPECT_FALSE(scopes.bind(event));
	EXPECT_FALSE(event.has_execution_scope());
}
TEST(FactDelivery, AcceptsLegacyAndIndividualPthreadGroups) {
	agent::FactOptions options{.job_id = "job", .linux_events = true};
	options.target_pid = 1;
	options.startup_probes = {"pthread_sync"};
	EXPECT_NO_THROW(options.validate());
	options.startup_probes = {"pthread_rwlock", "pthread_spin", "pthread_cond"};
	EXPECT_NO_THROW(options.validate());
	options.startup_probes = {"pthread_cond", "pthread_cond"};
	EXPECT_THROW(options.validate(), Error);
}

TEST(FactDelivery, RejectsInvalidScopeAndUnrepresentableClock) {
	agent::FactOptions options{.job_id = "job", .linux_events = true};
	EXPECT_THROW(options.validate(), Error);
	options.target_pid = 1;
	EXPECT_NO_THROW(options.validate());
	causality::ClockCalibrator clock;
	clock.add_sample("monotonic", {1, 1000});
	causality::v1::ClockStamp stamp;
	clock.apply("monotonic", std::numeric_limits<int64_t>::max(), stamp);
	EXPECT_FALSE(stamp.has_normalized_ns());
	EXPECT_FALSE(stamp.has_uncertainty_ns());
}

TEST(FactDelivery, ConcurrentProducersAndDrainPreserveIds) {
	agent::FactPipeline p({.host_id = "node", .job_id = "job", .reorder_window_ns = 0});
	std::vector<std::jthread> producers;
	for (int i = 0; i < 4; i++) {
		producers.emplace_back([&] {
			for (unsigned n = 0; n < 512; n++)
				EXPECT_TRUE(p.emit(wait_event("cpu", n)).ok());
		});
	}
	std::set<uint64_t> observed;
	auto drain = [&] {
		for (const auto& batch : p.drain_batches(1000))
			for (const auto& e : batch.events())
				EXPECT_TRUE(observed.insert(e.id().sequence()).second);
	};
	for (int i = 0; i < 10; i++)
		drain();
	producers.clear();
	drain();
	EXPECT_EQ(observed.size(), 2048u);
	EXPECT_EQ(p.dropped_count(), 0u);
}

TEST(FactDelivery, SplitsBelowCollectorByteLimit) {
	agent::FactPipeline p({.host_id = "node", .job_id = "job", .reorder_window_ns = 0});
	for (int i = 0; i < 150; i++) {
		auto e = wait_event("large", i);
		e.mutable_transition()->set_reason(std::string(60000, 'x'));
		ASSERT_TRUE(p.emit(std::move(e)).ok());
	}
	auto out = p.drain_batches(200);
	ASSERT_GT(out.size(), 1u);
	int count = 0;
	for (const auto& batch : out) {
		EXPECT_LE(batch.ByteSizeLong(), causality::kFactBatchBytes);
		count += batch.events_size();
	}
	EXPECT_EQ(count, 150);
}

TEST(FactDelivery, EnablesIsolatedSdkAgentOnlyWithAuthenticatedTls) {
	std::string cfg = R"(
node: host1
causality: {job_id: job-1, sdk_socket: /run/etrace/events.sock}
exporter:
  driver: grpc
  options:
    target: collector:4317
    token: test
    tls: {enabled: true}
)";
	EXPECT_NO_THROW(config::parse<app::agent::Config>(cfg));
	cfg.replace(cfg.find("enabled: true"), 13, "enabled: false, allow_insecure: true");
	EXPECT_THROW(config::parse<app::agent::Config>(cfg), Error);
}

TEST(FactDelivery, PinsConfiguredSdkPeerToSingleTarget) {
	const auto cfg = R"(
node: node
exporter: {driver: grpc, options: {target: "collector:4317", token: ingest, tls: {enabled: true}}}
causality: {job_id: job, target_pid: 21, sdk_socket: /run/etrace/facts.sock, sdk_peer_pid: 21}
)";
	auto loaded = config::parse<app::agent::Config>(cfg);
	EXPECT_EQ(loaded.causality.sdk_peer_pid, 21u);
	loaded.causality.sdk_peer_pid = 22;
	EXPECT_THROW(loaded.validate(), Error);
	loaded.causality.sdk_peer_pid = 21;
	loaded.causality.sdk_socket.clear();
	EXPECT_THROW(loaded.validate(), Error);
}

TEST(FactDelivery, DynamicSessionsRequireIndependentAuthenticatedFactTransport) {
	const std::string cfg = R"(
node: host1
sources: [{driver: offcpu}]
control:
  http: {listen: "127.0.0.1:9435", tls: {enabled: true, cert_file: /cert, key_file: /key}}
  tokens: [control]
  require_pod_identity: true
  allowed_probes: [sched_detail]
exporter:
  driver: grpc
  options:
    target: collector:4317
)";
	for (const auto* invalid : {"    token: ingest\n    tls: {enabled: false, allow_insecure: true}",
	                            "    token: control\n    tls: {enabled: true}", "    tls: {enabled: true}"})
		EXPECT_THROW(config::parse<app::agent::Config>(cfg + invalid), Error);
	EXPECT_NO_THROW(config::parse<app::agent::Config>(cfg + "    token: ingest\n    tls: {enabled: true}"));
}

TEST(WorkerLease, DoesNotReviveAnExpiredLease) {
	causality::LocalLeaseCoordinator c;
	auto lease = c.acquire("tenant:job", "worker", 0s);
	EXPECT_FALSE(lease);
	auto current = c.acquire("tenant:job", "worker", 10s);
	ASSERT_TRUE(current);
	EXPECT_FALSE(c.acquire("tenant:job", "worker", 10s));
	c.release(*current);
	EXPECT_FALSE(c.renew(*current, 10s));
}
}  // namespace
}  // namespace etrace
