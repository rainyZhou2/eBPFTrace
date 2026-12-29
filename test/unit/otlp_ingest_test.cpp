#include <gtest/gtest.h>
#include <httplib.h>

#include <cstdlib>
#include <filesystem>
#include <format>
#include <nlohmann/json.hpp>
#include <span>
#include <thread>

#include "agent/exporter/grpc.h"
#include "collector/auth.h"
#include "collector/grpc.h"
#include "collector/otlp.h"
#include "collector/service.h"
#include "opentelemetry/proto/collector/trace/v1/trace_service.grpc.pb.h"
#include "platform/grpc.h"
#include "platform/hex.h"
#include "query/http.h"
#include "query/service.h"
#include "storage/clickhouse/clickhouse.h"
#include "storage/memory/memory.h"
#include "testutil.h"
#include "tracing/tracing.h"

namespace etrace {
namespace {

using opentelemetry::proto::collector::trace::v1::ExportTraceServiceRequest;
using opentelemetry::proto::collector::trace::v1::ExportTraceServiceResponse;
using opentelemetry::proto::collector::trace::v1::TraceService;

std::string hex_bytes(std::string_view hex) {
	std::string out(hex.size() / 2, '\0');
	hex_decode(hex, std::span<uint8_t>(reinterpret_cast<uint8_t*>(out.data()), out.size()));
	return out;
}

TEST(OtlpIngest, GrpcAndHttpIngestAttributeOffCpuWithoutJaeger) {
	const std::string trace_hex = "4bf92f3577b34da6a3ce929d0e0e4736";
	const std::string root_hex = "a2fb4a1d1a96d312";
	const std::string child_hex = "00f067aa0ba902b7";
	const Time t0 = from_unix_nano(1'700'000'100'000'000'000LL);

	storage::memory::Store store(storage::memory::Options{1h}, [=] { return t0 + 1s; });
	telemetry::Registry reg(false);
	collector::OtlpTraceHandler otlp_handler(store, collector::Auth({"ingest-tok"}, false, false), 1000, reg,
	                                         log::Logger::discard());

	grpcx::ServerConfig gcfg;
	gcfg.listen = "127.0.0.1:0";
	gcfg.graceful_timeout = 1s;
	grpcx::Server gsrv(gcfg, log::Logger::discard());
	gsrv.register_service(&otlp_handler);
	std::stop_source gstop;
	std::thread gt([&] { gsrv.run(gstop.get_token()); });
	struct GrpcGuard {
		std::stop_source& s;
		std::thread& t;
		~GrpcGuard() {
			s.request_stop();
			if (t.joinable())
				t.join();
		}
	} gguard{gstop, gt};
	ASSERT_TRUE(testing::wait_for([&] { return gsrv.bound_port() != 0; }));

	// 1. Push root span over gRPC OTLP (:4317 equivalent).
	grpcx::ClientConfig ccfg;
	ccfg.target = "127.0.0.1:" + std::to_string(gsrv.bound_port());
	ccfg.token = "ingest-tok";
	ccfg.tls.allow_insecure = true;
	auto stub = TraceService::NewStub(grpcx::dial(ccfg));

	ExportTraceServiceRequest greq;
	auto* rs = greq.add_resource_spans();
	auto* svc_kv = rs->mutable_resource()->add_attributes();
	svc_kv->set_key("service.name");
	svc_kv->mutable_value()->set_string_value("pytorch-worker");
	auto* provider = rs->mutable_resource()->add_attributes();
	provider->set_key("etrace.provider");
	provider->mutable_value()->set_string_value("etrace.offcpu");
	auto* root = rs->add_scope_spans()->add_spans();
	root->set_trace_id(hex_bytes(trace_hex));
	root->set_span_id(hex_bytes(root_hex));
	root->set_name("forward_backward");
	root->set_start_time_unix_nano(static_cast<uint64_t>(unix_nano(t0)));
	root->set_end_time_unix_nano(static_cast<uint64_t>(unix_nano(t0 + 100ms)));

	grpc::ClientContext ctx;
	ctx.AddMetadata("authorization", "Bearer ingest-tok");
	ExportTraceServiceResponse gresp;
	auto st = stub->Export(&ctx, greq, &gresp);
	ASSERT_TRUE(st.ok()) << st.error_message();

	// 2. Push child span over HTTP OTLP JSON (/v1/traces).
	httplib::Server hsrv;
	otlp_handler.routes(hsrv);
	int hport = hsrv.bind_to_any_port("127.0.0.1");
	std::thread ht([&] { hsrv.listen_after_bind(); });
	struct HttpGuard {
		httplib::Server& s;
		std::thread& t;
		~HttpGuard() {
			s.stop();
			if (t.joinable())
				t.join();
		}
	} hguard{hsrv, ht};
	hsrv.wait_until_ready();

	nlohmann::json jreq = {
	        {"resourceSpans",
	         {{{"resource",
	            {{"attributes", {{{"key", "service.name"}, {"value", {{"stringValue", "pytorch-worker"}}}}}}}},
	           {"scopeSpans",
	            {{{"spans",
	               {{{"traceId", trace_hex},
	                 {"spanId", child_hex},
	                 {"parentSpanId", root_hex},
	                 {"name", "all_reduce_grads"},
	                 {"startTimeUnixNano", std::to_string(unix_nano(t0 + 20ms))},
	                 {"endTimeUnixNano", std::to_string(unix_nano(t0 + 80ms))},
	                 {"attributes", {{{"key", "nccl.op"}, {"value", {{"stringValue", "AllReduce"}}}}}}}}}}}}}}}};
	httplib::Client hcli("http://127.0.0.1:" + std::to_string(hport));
	auto hres = hcli.Post("/v1/traces", httplib::Headers{{"Authorization", "Bearer ingest-tok"}}, jreq.dump(),
	                      "application/json");
	ASSERT_TRUE(hres);
	ASSERT_EQ(hres->status, 200) << hres->body;

	// 3. Seed an off-CPU GPU wait attached to child_hex and query using driver="storage" (no Jaeger!).
	model::Batch batch;
	batch.id = "offcpu-1";
	batch.resource.node = "gpu-0";
	batch.window_start = t0;
	batch.window_end = t0 + 100ms;
	batch.events.push_back(
	        model::OffCPUEvent{model::Task{42, 43, "pt_main", "", {}},
	                           testing::frames({"waiting on ncclAllReduce", "cudaStreamSynchronize"}),
	                           {},
	                           t0 + 30ms,
	                           t0 + 70ms,
	                           model::OffCPUReason::gpu,
	                           *model::parse_trace_context(trace_hex, child_hex)});
	store.write_batch(batch);

	auto backend = tracing::open(config::parse<config::Plugin>("driver: storage\n"), &store);
	ASSERT_NE(backend, nullptr);
	EXPECT_TRUE(backend->supports_search());

	query::Service qsvc(store);
	storage::Filter window;
	window.from = t0 - 1s;
	window.to = t0 + 2s;
	auto report = qsvc.trace_report(backend.get(), trace_hex, window, 100);
	EXPECT_TRUE(report.partial.empty());
	ASSERT_FALSE(report.spans.empty());
	EXPECT_EQ(report.spans.front().span.attrs.at("resource.etrace.provider"), "etrace.offcpu");
	EXPECT_EQ(report.offcpu_total_ns, 40'000'000ULL);
	ASSERT_EQ(report.spans.size(), 2u);

	std::map<std::string, query::SpanOffCPU> by_name;
	for (const auto& sp : report.spans) {
		by_name[sp.span.name] = sp;
	}
	EXPECT_EQ(by_name["all_reduce_grads"].self_offcpu_ns, 40'000'000ULL);
	EXPECT_EQ(by_name["forward_backward"].offcpu_ns, 40'000'000ULL);
	EXPECT_EQ(by_name["forward_backward"].self_offcpu_ns, 0ULL);

	auto found = backend->search(tracing::SearchQuery{
	        .service = "pytorch-worker", .start = t0 - 1s, .end = t0 + 2s, .min_duration = 50ms, .limit = 10});
	ASSERT_EQ(found.size(), 1u);
	EXPECT_EQ(found[0].trace_id, trace_hex);
	EXPECT_EQ(found[0].root_service, "pytorch-worker");
	EXPECT_EQ(found[0].root_name, "forward_backward");
	EXPECT_EQ(found[0].duration_ns, 100'000'000ULL);
	EXPECT_EQ(found[0].span_count, 2u);
}

TEST(OtlpIngest, EnforcesAuthAndSpanBatchLimits) {
	storage::memory::Store store(storage::memory::Options{Duration(0)});
	telemetry::Registry reg(false);
	collector::OtlpTraceHandler handler(store, collector::Auth({"tok"}, false, false), 1, reg,
	                                    log::Logger::discard());

	httplib::Server hsrv;
	handler.routes(hsrv);
	int port = hsrv.bind_to_any_port("127.0.0.1");
	std::thread t([&] { hsrv.listen_after_bind(); });
	struct Guard {
		httplib::Server& s;
		std::thread& t;
		~Guard() {
			s.stop();
			if (t.joinable())
				t.join();
		}
	} guard{hsrv, t};
	hsrv.wait_until_ready();

	ExportTraceServiceRequest req;
	auto* ss = req.add_resource_spans()->add_scope_spans();
	for (int i = 0; i < 2; ++i) {
		auto* sp = ss->add_spans();
		sp->set_trace_id(hex_bytes("4bf92f3577b34da6a3ce929d0e0e4736"));
		sp->set_span_id(hex_bytes(i == 0 ? "00f067aa0ba902b7" : "a2fb4a1d1a96d312"));
		sp->set_name("op");
	}
	auto payload = req.SerializeAsString();

	httplib::Client cli("http://127.0.0.1:" + std::to_string(port));
	auto unauth = cli.Post("/v1/traces", payload, "application/x-protobuf");
	ASSERT_TRUE(unauth);
	EXPECT_EQ(unauth->status, 401);

	auto over_limit = cli.Post("/v1/traces", httplib::Headers{{"Authorization", "Bearer tok"}}, payload,
	                           "application/x-protobuf");
	ASSERT_TRUE(over_limit);
	EXPECT_EQ(over_limit->status, 400);
}

bool gen_cert_bundle(const std::string& dir, std::string_view prefix) {
	auto cmd = std::format(
	        "cd {} && openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN={}-ca -keyout {}-ca.key -out "
	        "{}-ca.pem && "
	        "openssl req -newkey rsa:2048 -nodes -subj /CN=localhost -keyout {}-srv.key -out {}-srv.csr && "
	        "printf 'subjectAltName=DNS:localhost,IP:127.0.0.1' > {}-ext && "
	        "openssl x509 -req -in {}-srv.csr -CA {}-ca.pem -CAkey {}-ca.key -CAcreateserial -days 1 -extfile "
	        "{}-ext -out {}-srv.pem",
	        dir, prefix, prefix, prefix, prefix, prefix, prefix, prefix, prefix, prefix, prefix, prefix);
	return std::system(("(" + cmd + ") >/dev/null 2>&1").c_str()) == 0;
}

TEST(OtlpIngest, GrpcTlsHotRotatesCertOnDiskWithoutServerRestart) {
	testing::TempDir pki;
	if (!gen_cert_bundle(pki.path(), "old") || !gen_cert_bundle(pki.path(), "new")) {
		GTEST_SKIP() << "openssl CLI not available";
	}
	const auto live_cert = pki / "live-srv.pem";
	const auto live_key = pki / "live-srv.key";
	std::filesystem::copy_file(pki / "old-srv.pem", live_cert, std::filesystem::copy_options::overwrite_existing);
	std::filesystem::copy_file(pki / "old-srv.key", live_key, std::filesystem::copy_options::overwrite_existing);

	storage::memory::Store store(storage::memory::Options{Duration(0)});
	telemetry::Registry reg(false);
	collector::Service svc(store, collector::DedupConfig{100, 1min}, collector::Limits{}, reg,
	                       log::Logger::discard());
	collector::GrpcHandler handler(svc, collector::Auth({"tok"}, false, false), wire::Limits{},
	                               log::Logger::discard());

	grpcx::ServerConfig sc;
	sc.listen = "127.0.0.1:0";
	sc.graceful_timeout = 1s;
	sc.tls.enabled = true;
	sc.tls.cert_file = live_cert;
	sc.tls.key_file = live_key;
	sc.tls.reload_interval = 1s;
	grpcx::Server srv(sc, log::Logger::discard());
	srv.register_service(&handler);
	std::stop_source stop;
	std::thread t([&] { srv.run(stop.get_token()); });
	struct Guard {
		std::stop_source& s;
		std::thread& t;
		~Guard() {
			s.request_stop();
			if (t.joinable())
				t.join();
		}
	} guard{stop, t};
	ASSERT_TRUE(testing::wait_for([&] { return srv.bound_port() != 0; }));

	// Client trusting ONLY new-ca MUST fail while old-srv.pem is active.
	agent::grpcexp::Options cli_new;
	cli_new.target = "127.0.0.1:" + std::to_string(srv.bound_port());
	cli_new.token = "tok";
	cli_new.timeout = 1s;
	cli_new.tls.enabled = true;
	cli_new.tls.ca_file = pki / "new-ca.pem";
	cli_new.tls.server_name = "localhost";
	cli_new.tls.reload_interval = 1s;

	agent::grpcexp::Exporter exp_new(cli_new);
	model::Batch b;
	b.id = "rot-1";
	b.resource.node = "n1";
	b.offcpu.push_back({});
	EXPECT_THROW(exp_new.export_batch({}, b), Error);

	// Atomically rotate live-srv.pem and live-srv.key to new-ca signed cert!
	std::filesystem::copy_file(pki / "new-srv.pem", pki / "live-srv.pem.tmp",
	                           std::filesystem::copy_options::overwrite_existing);
	std::filesystem::copy_file(pki / "new-srv.key", pki / "live-srv.key.tmp",
	                           std::filesystem::copy_options::overwrite_existing);
	std::filesystem::rename(pki / "live-srv.pem.tmp", live_cert);
	std::filesystem::rename(pki / "live-srv.key.tmp", live_key);

	// Wait for FileWatcherCertificateProvider (1s refresh) to pick up the rotated cert.
	bool rotated = testing::wait_for([&] {
		try {
			exp_new.export_batch({}, b);
			return true;
		} catch (...) {
			return false;
		}
	});
	EXPECT_TRUE(rotated) << "server did not hot-reload rotated TLS certificate";
}

TEST(ClickHouse, PersistsAndSearchesOtlpSpans) {
	const char* addr = std::getenv("ETRACE_CLICKHOUSE_ADDR");
	if (!addr) {
		GTEST_SKIP() << "ETRACE_CLICKHOUSE_ADDR not set";
	}
	storage::clickhouse::Options o;
	o.addrs = {addr};
	if (const char* u = std::getenv("ETRACE_CLICKHOUSE_USER")) {
		o.username = u;
	}
	if (const char* p = std::getenv("ETRACE_CLICKHOUSE_PASSWORD")) {
		o.password = p;
	}
	o.database = "etrace_spans_" + std::to_string(unix_nano(etrace::now()));
	storage::clickhouse::Store s(o);
	struct Drop {
		storage::clickhouse::Store& s;
		std::string db;
		~Drop() {
			try {
				s.execute("DROP DATABASE IF EXISTS " + storage::clickhouse::quote_ident(db));
			} catch (...) {
			}
		}
	} drop{s, o.database};

	const auto t0 = etrace::now();
	const std::string trace_id = "4bf92f3577b34da6a3ce929d0e0e4736";
	std::vector<storage::TraceSpan> spans{
	        {trace_id, "a2fb4a1d1a96d312", "", "trainer", "step", t0 - 100ms, t0, {{"epoch", "2"}}},
	        {trace_id,
	         "00f067aa0ba902b7",
	         "a2fb4a1d1a96d312",
	         "trainer",
	         "all_reduce",
	         t0 - 80ms,
	         t0 - 20ms,
	         {{"op", "ncclAllReduce"}}},
	};
	s.write_spans("span-batch-1", spans);
	s.write_spans("span-batch-1", spans);  // idempotent deduplication

	auto got = s.trace_spans(trace_id);
	ASSERT_EQ(got.size(), 2u);
	EXPECT_EQ(got[0].name, "step");
	EXPECT_EQ(got[0].attrs["epoch"], "2");
	EXPECT_EQ(got[1].parent_id, "a2fb4a1d1a96d312");
	EXPECT_EQ(got[1].attrs["op"], "ncclAllReduce");

	auto found = s.search_traces(storage::TraceSearch{
	        .from = t0 - 5s, .to = t0 + 5s, .service = "trainer", .min_duration = 50ms, .limit = 10});
	ASSERT_EQ(found.size(), 1u);
	EXPECT_EQ(found[0].trace_id, trace_id);
	EXPECT_EQ(found[0].root_service, "trainer");
	EXPECT_EQ(found[0].root_name, "step");
	EXPECT_EQ(found[0].span_count, 2u);
}

}  // namespace
}  // namespace etrace
