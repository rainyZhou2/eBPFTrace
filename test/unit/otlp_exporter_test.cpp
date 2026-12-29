#include <gtest/gtest.h>
#include <httplib.h>

#include <mutex>
#include <set>
#include <thread>

#include "agent/exporter/otlp.h"
#include "agent/plugin.h"
#include "platform/grpc.h"
#include "platform/hex.h"
#include "testutil.h"

namespace etrace {
namespace {

using opentelemetry::proto::collector::profiles::v1development::ExportProfilesServiceRequest;
using opentelemetry::proto::collector::profiles::v1development::ExportProfilesServiceResponse;
using opentelemetry::proto::collector::profiles::v1development::ProfilesService;
using opentelemetry::proto::collector::trace::v1::ExportTraceServiceRequest;
using opentelemetry::proto::collector::trace::v1::ExportTraceServiceResponse;
using opentelemetry::proto::collector::trace::v1::TraceService;

model::Batch sample_otlp_batch() {
	auto now = from_unix_nano(1'700'000'010'000'000'000LL);
	auto req_tc = *model::parse_trace_context("4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7");
	auto waker_tc = *model::parse_trace_context("11112222333344445555666677778888", "9999aaaabbbbcccc");
	model::PodRef pod{"pod-uid-1", "trainer-0", "ai-train", "pytorch"};

	model::Batch b;
	b.id = "batch-otlp-1";
	b.resource = model::Resource{"gpu-node-01", "agent-01", "0.2.0", {{"cluster", "h100-east"}}};
	b.window_start = now - 10s;
	b.window_end = now;

	b.offcpu.push_back(model::OffCPUSample{model::Task{100, 101, "pt_main_thread", "cid-1", pod},
	                                       {model::Frame{0, "futex_wait", "[kernel]", model::FrameKind::kernel},
	                                        model::Frame{0, "dataloader_next", "train.py", model::FrameKind::user}},
	                                       {},
	                                       15'000'000,
	                                       3,
	                                       model::OffCPUReason::blocked});
	b.offcpu.push_back(model::OffCPUSample{
	        model::Task{100, 101, "pt_main_thread", "cid-1", pod},
	        {model::Frame{0, "waiting on ncclAllReduce", "[gpu]", model::FrameKind::user},
	         model::Frame{0, "ncclDevKernel_AllReduce", model::kGpuKernelModule, model::FrameKind::gpu_kernel},
	         model::Frame{0, "cudaStreamSynchronize", "libcudart.so.12", model::FrameKind::user}},
	        {},
	        40'000'000,
	        1,
	        model::OffCPUReason::gpu});

	model::Hop waker_hop;
	waker_hop.task = model::Task{200, 201, "io_worker", "cid-1", pod};
	waker_hop.wake_stack = {model::Frame{0, "futex_wake", "[kernel]", model::FrameKind::kernel}};
	waker_hop.wait_ns = 12'000'000;
	waker_hop.trace = waker_tc;
	waker_hop.wake_evidence = model::Evidence::observed;

	// Slow GPU wait event (40 ms) attached to active business span.
	model::OffCPUEvent gpu_ev;
	gpu_ev.task = model::Task{100, 101, "pt_main_thread", "cid-1", pod};
	gpu_ev.stack = b.offcpu[1].stack;
	gpu_ev.chain = {waker_hop};
	gpu_ev.start = now - 50ms;
	gpu_ev.end = now - 10ms;
	gpu_ev.reason = model::OffCPUReason::gpu;
	gpu_ev.trace = req_tc;
	gpu_ev.gpu = model::GPUWait{0x7f001000, 4};
	b.events.push_back(gpu_ev);

	// Fast blocked event (2 ms) below a 10ms min_span_duration filter.
	model::OffCPUEvent fast_ev;
	fast_ev.task = model::Task{100, 102, "pt_worker", "cid-1", pod};
	fast_ev.stack = b.offcpu[0].stack;
	fast_ev.start = now - 5ms;
	fast_ev.end = now - 3ms;
	fast_ev.reason = model::OffCPUReason::blocked;
	fast_ev.trace = req_tc;
	b.events.push_back(fast_ev);

	return b;
}

TEST(OtlpExporter, BuildsProfilesWithDictionaryInvariantsAndSpanLinks) {
	agent::otlp::Options opts;
	opts.protocol = "http_protobuf";
	opts.url = "http://127.0.0.1:4318";
	opts.service_name = "llm-trainer";
	opts.validate();

	agent::otlp::Exporter exp(opts);
	auto b = sample_otlp_batch();
	b.resource.labels["service.name"] = "spoof";
	b.resource.labels["etrace.provider"] = "spoof";
	auto req = exp.build_profiles(b);

	// Dictionary table[0] zero-value invariants mandated by profiles.proto.
	const auto& dict = req.dictionary();
	ASSERT_GE(dict.string_table_size(), 2);
	EXPECT_EQ(dict.string_table(0), "");
	ASSERT_GE(dict.mapping_table_size(), 2);
	EXPECT_EQ(dict.mapping_table(0).filename_strindex(), 0);
	ASSERT_GE(dict.location_table_size(), 2);
	EXPECT_EQ(dict.location_table(0).lines_size(), 0);
	ASSERT_GE(dict.function_table_size(), 2);
	EXPECT_EQ(dict.function_table(0).name_strindex(), 0);
	ASSERT_GE(dict.link_table_size(), 2);
	EXPECT_EQ(dict.link_table(0).trace_id(), std::string(16, '\0'));
	EXPECT_EQ(dict.link_table(0).span_id(), std::string(8, '\0'));
	ASSERT_GE(dict.attribute_table_size(), 2);
	EXPECT_EQ(dict.attribute_table(0).key_strindex(), 0);
	ASSERT_GE(dict.stack_table_size(), 2);
	EXPECT_EQ(dict.stack_table(0).location_indices_size(), 0);

	// Verify link_table[1] holds the traced event's trace_id & span_id.
	const auto& link = dict.link_table(1);
	EXPECT_EQ(hex_encode(std::span<const uint8_t>(reinterpret_cast<const uint8_t*>(link.trace_id().data()),
	                                              link.trace_id().size())),
	          "4bf92f3577b34da6a3ce929d0e0e4736");
	EXPECT_EQ(hex_encode(std::span<const uint8_t>(reinterpret_cast<const uint8_t*>(link.span_id().data()),
	                                              link.span_id().size())),
	          "00f067aa0ba902b7");

	// Verify Resource attributes and separated off_cpu / gpu_wait profiles.
	ASSERT_EQ(req.resource_profiles_size(), 1);
	const auto& rp = req.resource_profiles(0);
	std::map<std::string, std::string> res_attrs;
	for (const auto& kv : rp.resource().attributes()) {
		res_attrs[kv.key()] = kv.value().string_value();
	}
	EXPECT_EQ(res_attrs["service.name"], "llm-trainer");
	EXPECT_EQ(res_attrs["host.name"], "gpu-node-01");
	EXPECT_EQ(res_attrs["k8s.namespace.name"], "ai-train");
	EXPECT_EQ(res_attrs["k8s.pod.name"], "trainer-0");
	EXPECT_EQ(res_attrs["cluster"], "h100-east");
	EXPECT_EQ(res_attrs["etrace.provider"], "etrace.offcpu");
	EXPECT_EQ(res_attrs["etrace.conversion.version"], "1");
	EXPECT_EQ(res_attrs["etrace.evidence.kind"], "observation");
	EXPECT_EQ(res_attrs.size(), static_cast<size_t>(rp.resource().attributes_size()));

	int offcpu_profiles = 0, gpu_profiles = 0, linked_samples = 0;
	for (const auto& sp : rp.scope_profiles()) {
		for (const auto& prof : sp.profiles()) {
			EXPECT_EQ(prof.profile_id().size(), 16u);
			const auto& st_name = dict.string_table(prof.sample_type().type_strindex());
			if (st_name == "off_cpu") {
				offcpu_profiles++;
			} else if (st_name == "gpu_wait") {
				gpu_profiles++;
			}
			for (const auto& smp : prof.samples()) {
				EXPECT_GT(smp.stack_index(), 0);
				if (smp.link_index() > 0) {
					linked_samples++;
					EXPECT_TRUE(st_name == "off_cpu_event" || st_name == "gpu_wait_event");
					ASSERT_EQ(smp.timestamps_unix_nano_size(), smp.values_size());
				}
			}
		}
	}
	EXPECT_GE(offcpu_profiles, 1);
	EXPECT_GE(gpu_profiles, 1);
	EXPECT_EQ(linked_samples, 2);
}

TEST(OtlpExporter, KeepsDistinctFramesAndEventAttributesInOneResource) {
	agent::otlp::Options opts;
	opts.protocol = "http_protobuf";
	opts.url = "https://profiles.example";
	agent::otlp::Exporter exporter(opts);
	auto batch = sample_otlp_batch();
	batch.events.resize(2);
	for (size_t i = 0; i < batch.events.size(); ++i) {
		auto& event = batch.events[i];
		event.evidence_id = std::string(64, static_cast<char>('a' + i));
		event.stack = {{0, i == 0 ? "first" : "second", "libworker.so", model::FrameKind::user}};
		event.task.tid = static_cast<uint32_t>(41 + i);
	}
	const auto request = exporter.build_profiles(batch);
	const auto& dict = request.dictionary();
	std::set<std::string> functions, refs;
	std::set<int64_t> tids;
	for (const auto& fn : dict.function_table())
		functions.insert(dict.string_table(fn.name_strindex()));
	for (const auto& attr : dict.attribute_table()) {
		auto& key = dict.string_table(attr.key_strindex());
		if (key == "etrace.evidence.ref")
			refs.insert(attr.value().string_value());
		if (key == "thread.id")
			tids.insert(attr.value().int_value());
	}
	EXPECT_TRUE(functions.contains("first") && functions.contains("second"));
	EXPECT_EQ(refs.size(), 2u);
	EXPECT_EQ(tids.size(), 2u);
}

TEST(OtlpExporter, RejectsInconsistentHttpCredentialsAndTlsSettings) {
	agent::otlp::Options opts;
	opts.protocol = "http_protobuf";
	opts.url = "http://profiles.example";
	opts.token = "test-token";
	EXPECT_THROW(opts.validate(), Error);
	opts.url = "https://profiles.example";
	EXPECT_NO_THROW(opts.validate());
	opts.tls.insecure_skip_verify = true;
	EXPECT_THROW(opts.validate(), Error);
}

TEST(OtlpExporter, BuildsDeterministicChildSpansWithThresholdAndWakerLink) {
	agent::otlp::Options opts;
	opts.protocol = "http_protobuf";
	opts.url = "http://127.0.0.1:4318";
	opts.min_span_duration = 10ms;
	opts.validate();

	agent::otlp::Exporter exp(opts);
	auto b = sample_otlp_batch();
	auto req1 = exp.build_traces(b);
	auto req2 = exp.build_traces(b);

	ASSERT_EQ(req1.resource_spans_size(), 1);
	const auto& spans = req1.resource_spans(0).scope_spans(0).spans();
	// Only the 40ms GPU wait exceeds min_span_duration=10ms; the 2ms wait is filtered out.
	ASSERT_EQ(spans.size(), 1);
	const auto& sp = spans.Get(0);
	EXPECT_EQ(sp.span_id().size(), 8u);
	EXPECT_EQ(sp.span_id(), req2.resource_spans(0).scope_spans(0).spans(0).span_id())
	        << "span_id must be deterministic across retries";
	EXPECT_EQ(hex_encode(std::span<const uint8_t>(reinterpret_cast<const uint8_t*>(sp.trace_id().data()),
	                                              sp.trace_id().size())),
	          "4bf92f3577b34da6a3ce929d0e0e4736");
	EXPECT_EQ(hex_encode(std::span<const uint8_t>(reinterpret_cast<const uint8_t*>(sp.parent_span_id().data()),
	                                              sp.parent_span_id().size())),
	          "00f067aa0ba902b7");
	EXPECT_EQ(sp.name(), "gpu.wait/ncclAllReduce");
	EXPECT_EQ(sp.end_time_unix_nano() - sp.start_time_unix_nano(), 40'000'000ULL);

	std::map<std::string, std::string> attrs;
	for (const auto& kv : sp.attributes()) {
		if (kv.value().has_string_value()) {
			attrs[kv.key()] = kv.value().string_value();
		}
	}
	EXPECT_EQ(attrs["etrace.reason"], "gpu");
	EXPECT_EQ(attrs["etrace.waker.comm"], "io_worker");

	// Waker hop carried an active trace context -> attached as Span Link!
	ASSERT_EQ(sp.links_size(), 1);
	EXPECT_EQ(hex_encode(std::span<const uint8_t>(reinterpret_cast<const uint8_t*>(sp.links(0).trace_id().data()),
	                                              sp.links(0).trace_id().size())),
	          "11112222333344445555666677778888");
}

class FakeOtlpGrpcCollector final : public ProfilesService::Service, public TraceService::Service {
public:
	std::mutex mu;
	int profile_calls = 0;
	int trace_calls = 0;
	std::string seen_auth;
	std::string seen_org;
	int rejected = 0;
	grpc::StatusCode force_code = grpc::StatusCode::OK;

	grpc::Status Export(grpc::ServerContext* ctx, const ExportProfilesServiceRequest* req,
	                    ExportProfilesServiceResponse* response) override {
		std::lock_guard lock(mu);
		if (force_code != grpc::StatusCode::OK) {
			return grpc::Status(force_code, "forced");
		}
		for (const auto& [k, v] : ctx->client_metadata()) {
			std::string key(k.data(), k.size());
			if (key == "authorization")
				seen_auth.assign(v.data(), v.size());
			if (key == "x-scope-orgid")
				seen_org.assign(v.data(), v.size());
		}
		EXPECT_GT(req->resource_profiles_size(), 0);
		profile_calls++;
		if (rejected)
			response->mutable_partial_success()->set_rejected_profiles(rejected);
		return grpc::Status::OK;
	}

	grpc::Status Export(grpc::ServerContext*, const ExportTraceServiceRequest* req,
	                    ExportTraceServiceResponse*) override {
		std::lock_guard lock(mu);
		if (force_code != grpc::StatusCode::OK) {
			return grpc::Status(force_code, "forced");
		}
		EXPECT_GT(req->resource_spans_size(), 0);
		trace_calls++;
		return grpc::Status::OK;
	}
};

TEST(OtlpExporter, ExportsProfilesAndSpansOverGrpcAndHttp) {
	FakeOtlpGrpcCollector svc;
	grpcx::ServerConfig sc;
	sc.listen = "127.0.0.1:0";
	sc.graceful_timeout = 1s;
	grpcx::Server srv(sc, log::Logger::discard());
	srv.register_service(static_cast<ProfilesService::Service*>(&svc));
	srv.register_service(static_cast<TraceService::Service*>(&svc));
	std::stop_source stop;
	std::thread t([&] { srv.run(stop.get_token()); });
	struct GrpcStopGuard {
		std::stop_source& stop;
		std::thread& t;
		~GrpcStopGuard() {
			stop.request_stop();
			if (t.joinable()) {
				t.join();
			}
		}
	} grpc_guard{stop, t};
	ASSERT_TRUE(testing::wait_for([&] { return srv.bound_port() != 0; }));

	config::Plugin cfg = config::parse<config::Plugin>(
	        "driver: otlp\noptions:\n  protocol: grpc\n  target: 127.0.0.1:" + std::to_string(srv.bound_port()) +
	        "\n  token: otlp-tok\n  tenant_id: org-a\n  tls:\n    allow_insecure: true\n");
	telemetry::Registry reg(false);
	auto exp = agent::new_exporter(cfg, agent::Deps{log::Logger::discard(), reg, "/proc"});
	ASSERT_NE(exp, nullptr);

	EXPECT_NO_THROW(exp->export_batch({}, sample_otlp_batch()));
	{
		std::lock_guard lock(svc.mu);
		EXPECT_EQ(svc.profile_calls, 1);
		EXPECT_EQ(svc.trace_calls, 1);
		EXPECT_EQ(svc.seen_auth, "Bearer otlp-tok");
		EXPECT_EQ(svc.seen_org, "org-a");
		svc.force_code = grpc::StatusCode::INVALID_ARGUMENT;
	}
	EXPECT_THROW(exp->export_batch({}, sample_otlp_batch()), agent::PermanentError);
	{
		std::lock_guard lock(svc.mu);
		svc.force_code = grpc::StatusCode::PERMISSION_DENIED;
	}
	EXPECT_THROW(exp->export_batch({}, sample_otlp_batch()), agent::PermanentError);
	{
		std::lock_guard lock(svc.mu);
		svc.force_code = grpc::StatusCode::OK;
		svc.rejected = 1;
	}
	EXPECT_THROW(exp->export_batch({}, sample_otlp_batch()), agent::PermanentError);
	{
		std::lock_guard lock(svc.mu);
		svc.rejected = 0;
		svc.force_code = grpc::StatusCode::UNAVAILABLE;
	}
	try {
		exp->export_batch({}, sample_otlp_batch());
		FAIL() << "UNAVAILABLE must throw retryable Error";
	} catch (const agent::PermanentError&) {
		FAIL() << "UNAVAILABLE must not throw PermanentError";
	} catch (const Error&) {
	}

	// Also test HTTP/protobuf transport.
	std::atomic<int> http_profiles{0}, http_traces{0}, rejected{0}, trace_status{200};
	std::atomic<bool> malformed{false};
	httplib::Server hsrv;
	hsrv.Post("/v1development/profiles", [&](const httplib::Request& req, httplib::Response& res) {
		EXPECT_EQ(req.get_header_value("Content-Type"), "application/x-protobuf");
		EXPECT_EQ(req.get_header_value("X-Scope-OrgID"), "org-http");
		ExportProfilesServiceRequest parsed;
		ASSERT_TRUE(parsed.ParseFromString(req.body));
		http_profiles++;
		ExportProfilesServiceResponse reply;
		reply.mutable_partial_success()->set_rejected_profiles(rejected.load());
		reply.mutable_partial_success()->set_error_message("sensitive details");
		res.set_content(malformed ? "bad" : reply.SerializeAsString(), "application/x-protobuf");
	});
	hsrv.Post("/v1/traces", [&](const httplib::Request& req, httplib::Response& res) {
		ExportTraceServiceRequest parsed;
		ASSERT_TRUE(parsed.ParseFromString(req.body));
		http_traces++;
		res.status = trace_status.load();
	});
	int hport = hsrv.bind_to_any_port("127.0.0.1");
	std::thread ht([&] { hsrv.listen_after_bind(); });
	struct HttpStopGuard {
		httplib::Server& srv;
		std::thread& t;
		~HttpStopGuard() {
			srv.stop();
			if (t.joinable()) {
				t.join();
			}
		}
	} http_guard{hsrv, ht};
	hsrv.wait_until_ready();

	agent::otlp::Options hopts;
	hopts.protocol = "http_protobuf";
	hopts.url = "http://127.0.0.1:" + std::to_string(hport);
	hopts.tenant_id = "org-http";
	hopts.validate();
	agent::otlp::Exporter hexp(hopts);
	EXPECT_NO_THROW(hexp.export_batch({}, sample_otlp_batch()));
	EXPECT_EQ(http_profiles, 1);
	EXPECT_EQ(http_traces, 1);
	rejected = 2;
	trace_status = 503;
	try {
		hexp.export_batch({}, sample_otlp_batch());
		FAIL();
	} catch (const agent::PermanentError&) {
		FAIL() << "retry pending trace only";
	} catch (const Error&) {
	}
	trace_status = 200;
	EXPECT_THROW(hexp.export_batch({}, sample_otlp_batch()), agent::PermanentError);
	EXPECT_EQ(http_profiles, 2);
	EXPECT_EQ(http_traces, 3);
	malformed = true;
	EXPECT_THROW(hexp.export_batch({}, sample_otlp_batch()), agent::PermanentError);
	malformed = false;
	rejected = 0;
	EXPECT_NO_THROW(hexp.export_batch({}, sample_otlp_batch()));
	std::stop_source cancelled;
	cancelled.request_stop();
	auto before = http_profiles.load();
	EXPECT_THROW(hexp.export_batch(cancelled.get_token(), sample_otlp_batch()), Error);
	EXPECT_EQ(http_profiles, before);
}

}  // namespace
}  // namespace etrace
