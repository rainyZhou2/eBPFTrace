#include <gtest/gtest.h>

#include <thread>
#include "agent/exporter/grpc.h"
#include "collector/causality/legacy.h"
#include "collector/grpc.h"
#include "core/causality/facts.h"
#include "model/offcpu_evidence.h"
#include "platform/grpc.h"
#include "testutil.h"
#include "wire/wire.h"

namespace etrace {
namespace {
class Observations final : public causality::FactWriter {
public:
	void write_facts(std::string_view, const causality::v1::FactBatch& batch) override {
		for (const auto& event : batch.events())
			events.push_back(event);
	}
	std::vector<causality::v1::Event> events;
};

model::Batch waits() {
	model::Batch b;
	b.resource.node = "host";
	b.resource.agent_id = "agent";
	b.resource.labels["job_attempt"] = "job";
	b.id = "batch";
	b.window_start = now();
	b.window_end = b.window_start + 1s;
	model::OffCPUEvent e;
	e.reason = model::OffCPUReason::blocked;
	e.trace.trace_id[0] = 33;
	e.trace.span_id[0] = 41;
	e.start = b.window_start;
	e.end = b.window_end;
	e.stack.push_back({.function = "secret_symbol"});
	b.events = {e, e};
	return b;
}

TEST(OffcpuEvidence, LegacyConversionPinsDistinctReferencesAcrossRetries) {
	auto batch = waits();
	Observations writer;
	collector::write_legacy_observations(writer, "tenant", batch);
	collector::write_legacy_observations(writer, "tenant", batch);
	ASSERT_EQ(writer.events.size(), 4u);
	const auto& interval = writer.events.front().observation();
	EXPECT_EQ(writer.events.front().trace_id().size(), 16u);
	EXPECT_EQ(writer.events.front().span_id().size(), 8u);
	ASSERT_EQ(interval.evidence_ref().size(), 64u);
	EXPECT_EQ(interval.evidence_ref(), model::offcpu_evidence_id(batch, "job", 0));
	EXPECT_NE(interval.evidence_ref(), model::offcpu_evidence_id(batch, "other", 0));
	auto event = writer.events[0];
	ASSERT_TRUE(causality::valid(event));
	event.set_provider("etrace-linux");
	EXPECT_FALSE(causality::valid(event));
	event.set_provider("etrace.offcpu");
	event.mutable_observation()->set_evidence_ref("bad");
	EXPECT_FALSE(causality::valid(event));
	EXPECT_EQ(interval.SerializeAsString(), writer.events[2].observation().SerializeAsString());
	EXPECT_NE(interval.SerializeAsString(), writer.events[1].observation().SerializeAsString());
	EXPECT_EQ(interval.SerializeAsString().find("secret_symbol"), std::string::npos);
}

TEST(OffcpuEvidence, RawWirePreservesSelectedRowsAndRejectsSubstitution) {
	auto batch = waits();
	batch.resource.labels.clear();
	batch.evidence_job = "job";
	batch.events[1].evidence_id = model::offcpu_evidence_id(batch, batch.evidence_job, 1);
	etrace::v1::Batch wire_batch;
	wire::to_proto(batch, wire_batch);
	const auto restored = wire::from_proto(wire_batch);
	EXPECT_EQ(restored.evidence_job, "job");
	EXPECT_TRUE(restored.events[0].evidence_id.empty());
	EXPECT_EQ(restored.events[1].evidence_id, batch.events[1].evidence_id);
	wire_batch.set_evidence_job("other");
	EXPECT_THROW(wire::from_proto(wire_batch), wire::InvalidBatch);
	wire_batch.set_evidence_job("job");
	wire_batch.mutable_events()->SwapElements(0, 1);
	EXPECT_THROW(wire::from_proto(wire_batch), wire::InvalidBatch);
	wire_batch.clear_evidence_job();
	wire_batch.mutable_events(0)->clear_evidence_id();
	EXPECT_TRUE(wire::from_proto(wire_batch).evidence_job.empty());
}

TEST(OffcpuEvidence, SplitDeliveryPreservesAuthorizedOriginalOrdinalsAfterOversizeDrop) {
	struct Sink : collector::Ingester {
		std::mutex lock;
		std::vector<std::string> ids;
		bool ingest(const model::Batch& batch) override {
			std::lock_guard hold(lock);
			if (batch.evidence_tenant == "tenant" && batch.evidence_job == "job")
				for (const auto& event : batch.events)
					ids.push_back(event.evidence_id);
			return false;
		}
	} sink;
	Observations facts;
	collector::FactPolicy policy;
	policy.evidence_grants = {{"selected", "job", "host", "etrace.offcpu"}};
	collector::GrpcHandler handler(sink, collector::Auth({"selected", "other"}, false, false), {},
	                               log::Logger::discard(), &facts, "tenant", policy);
	grpcx::ServerConfig sc;
	sc.listen = "127.0.0.1:0";
	sc.graceful_timeout = 1s;
	grpcx::Server server(sc, log::Logger::discard());
	server.register_service(&handler);
	std::jthread listening([&](std::stop_token stop) { server.run(stop); });
	ASSERT_TRUE(testing::wait_for([&] { return server.bound_port() != 0; }));
	agent::grpcexp::Options opts;
	opts.target = "127.0.0.1:" + std::to_string(server.bound_port());
	opts.max_send_msg_bytes = 4096;
	opts.tls.allow_insecure = true;
	auto batch = waits();
	batch.resource.labels.clear();
	batch.evidence_job = "job";
	batch.events.resize(60, batch.events[0]);
	std::vector<std::string> expected;
	for (size_t i = 0; i < batch.events.size(); ++i) {
		auto& event = batch.events[i];
		event.evidence_id = model::offcpu_evidence_id(batch, batch.evidence_job, i);
		if (i == 12)
			event.stack.front().function = std::string(5000, 'x');
		else
			expected.push_back(event.evidence_id);
	}
	opts.token = "other";
	EXPECT_THROW(agent::grpcexp::Exporter(opts).export_batch({}, batch), agent::PermanentError);
	opts.token = "selected";
	EXPECT_THROW(agent::grpcexp::Exporter(opts).export_batch({}, batch), agent::PermanentError);
	std::lock_guard hold(sink.lock);
	ASSERT_EQ(sink.ids.size(), expected.size());
	EXPECT_EQ(sink.ids, expected);
	EXPECT_TRUE(facts.events.empty());
}
}  // namespace
}  // namespace etrace
