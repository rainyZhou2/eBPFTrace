#include <gtest/gtest.h>
#include <httplib.h>

#include <array>
#include <atomic>
#include <map>
#include <nlohmann/json.hpp>
#include <thread>

#include "opentelemetry/proto/trace/v1/trace.pb.h"
#include "platform/hex.h"
#include "platform/url.h"
#include "query/http.h"
#include "query/service.h"
#include "storage/memory/memory.h"
#include "tracing/jaeger.h"
#include "tracing/tempo.h"
#include "tracing/tracing.h"

namespace etrace {
namespace {

class LoopbackServer {
public:
	explicit LoopbackServer(const std::function<void(httplib::Server&)>& setup) {
		setup(srv_);
		port_ = srv_.bind_to_any_port("127.0.0.1");
		thread_ = std::thread([this] { srv_.listen_after_bind(); });
		srv_.wait_until_ready();
	}
	~LoopbackServer() {
		srv_.stop();
		thread_.join();
	}
	std::string url() const { return "http://127.0.0.1:" + std::to_string(port_); }

private:
	httplib::Server srv_;
	int port_ = 0;
	std::thread thread_;
};

std::string hex_to_bytes(std::string_view hex) {
	std::string out(hex.size() / 2, '\0');
	hex_decode(hex, std::span<uint8_t>(reinterpret_cast<uint8_t*>(out.data()), out.size()));
	return out;
}

TEST(Tempo, FetchesProtobufTraceWithNanosecondPrecisionAndHeaders) {
	const std::string trace_hex = "4bf92f3577b34da6a3ce929d0e0e4736";
	const std::string root_hex = "a2fb4a1d1a96d312";
	const std::string child_hex = "00f067aa0ba902b7";

	LoopbackServer srv([&](httplib::Server& s) {
		s.Get(R"(/api/v2/traces/(.*))", [&](const httplib::Request& req, httplib::Response& res) {
			if (req.get_header_value("X-Scope-OrgID") != "tenant-ai") {
				res.status = 401;
				return;
			}
			if (req.get_header_value("Authorization") != "Bearer tempo-secret") {
				res.status = 403;
				return;
			}
			if (req.get_header_value("Accept").find("application/protobuf") == std::string::npos) {
				res.status = 406;
				return;
			}
			if (req.matches[1] != trace_hex) {
				res.status = 404;
				return;
			}
			opentelemetry::proto::trace::v1::TracesData td;
			auto* rs = td.add_resource_spans();
			auto* attr = rs->mutable_resource()->add_attributes();
			attr->set_key("service.name");
			attr->mutable_value()->set_string_value("trainer");
			auto* provider = rs->mutable_resource()->add_attributes();
			provider->set_key("etrace.provider");
			provider->mutable_value()->set_string_value("etrace.offcpu");

			auto* ss = rs->add_scope_spans();
			auto* root = ss->add_spans();
			root->set_trace_id(hex_to_bytes(trace_hex));
			root->set_span_id(hex_to_bytes(root_hex));
			root->set_name("train_step");
			root->set_start_time_unix_nano(1'700'000'000'000'000'123ULL);
			root->set_end_time_unix_nano(1'700'000'000'050'000'987ULL);

			auto* child = ss->add_spans();
			child->set_trace_id(hex_to_bytes(trace_hex));
			child->set_span_id(hex_to_bytes(child_hex));
			child->set_parent_span_id(hex_to_bytes(root_hex));
			child->set_name("nccl.all_reduce");
			child->set_start_time_unix_nano(1'700'000'000'010'000'005ULL);
			child->set_end_time_unix_nano(1'700'000'000'040'000'009ULL);
			auto* kv1 = child->add_attributes();
			kv1->set_key("nccl.group");
			kv1->mutable_value()->set_string_value("dp-0");
			auto* kv2 = child->add_attributes();
			kv2->set_key("rank");
			kv2->mutable_value()->set_int_value(3);
			auto* kv3 = child->add_attributes();
			kv3->set_key("async");
			kv3->mutable_value()->set_bool_value(true);

			res.set_content(td.SerializeAsString(), "application/protobuf");
		});
	});

	tracing::tempo::Options opts;
	opts.url = srv.url();
	opts.tenant_id = "tenant-ai";
	opts.token = "tempo-secret";
	opts.validate();

	tracing::tempo::Backend b(opts);
	auto spans = b.trace(trace_hex);
	ASSERT_EQ(spans.size(), 2u);
	EXPECT_EQ(spans[0].span_id, root_hex);
	EXPECT_TRUE(spans[0].parent_id.empty());
	EXPECT_EQ(spans[0].service, "trainer");
	EXPECT_EQ(spans[0].attrs["resource.etrace.provider"], "etrace.offcpu");
	EXPECT_EQ(unix_nano(spans[0].start), 1'700'000'000'000'000'123LL);
	EXPECT_EQ(unix_nano(spans[0].end), 1'700'000'000'050'000'987LL);
	EXPECT_EQ(spans[0].duration(), Duration(50'000'864));

	EXPECT_EQ(spans[1].span_id, child_hex);
	EXPECT_EQ(spans[1].parent_id, root_hex);
	EXPECT_EQ(spans[1].name, "nccl.all_reduce");
	EXPECT_EQ(spans[1].attrs["nccl.group"], "dp-0");
	EXPECT_EQ(spans[1].attrs["rank"], "3");
	EXPECT_EQ(spans[1].attrs["async"], "true");

	EXPECT_THROW(b.trace("ffffffffffffffffffffffffffffffff"), tracing::NotFound);
}

TEST(Tempo, DecodesOtlpJsonFallbackWithBase64AndHexIds) {
	const std::string trace_hex = "4bf92f3577b34da6a3ce929d0e0e4736";
	const std::string root_hex = "a2fb4a1d1a96d312";
	const std::string child_hex = "00f067aa0ba902b7";
	const std::string root_b64 = base64_encode(hex_to_bytes(root_hex));
	const std::string zero_b64 = base64_encode(std::string(8, '\0'));

	LoopbackServer srv([&](httplib::Server& s) {
		// Simulate Tempo v1-only deployment where /api/v2/traces returns 404
		// while /api/traces/<id> returns OTLP JSON `batches` with base64/hex IDs.
		s.Get(R"(/api/v2/traces/(.*))",
		      [](const httplib::Request&, httplib::Response& res) { res.status = 404; });
		s.Get(R"(/api/traces/(.*))", [&](const httplib::Request& req, httplib::Response& res) {
			if (req.get_header_value("Authorization").find("Basic ") != 0) {
				res.status = 401;
				return;
			}
			if (req.matches[1] != trace_hex) {
				res.status = 404;
				return;
			}
			nlohmann::json payload = {
			        {"batches",
			         {{{"resource",
			            {{"attributes",
			              {{{"key", "service.name"}, {"value", {{"stringValue", "gateway"}}}}}}}},
			           {"scopeSpans",
			            {{{"spans",
			               {{{"spanId", root_b64},
			                 {"parentSpanId", zero_b64},
			                 {"name", "POST /infer"},
			                 {"startTimeUnixNano", "1700000000000000010"},
			                 {"endTimeUnixNano", "1700000000005000099"}},
			                {{"spanId", child_hex},
			                 {"parentSpanId", root_b64},
			                 {"name", "tokenize"},
			                 {"startTimeUnixNano", 1700000000001000000ULL},
			                 {"endTimeUnixNano", 1700000000002000000ULL},
			                 {"attributes",
			                  {{{"key", "tokens"}, {"value", {{"intValue", "128"}}}}}}}}}}}}}}}};
			res.set_content(payload.dump(), "application/json; charset=utf-8");
		});
	});

	tracing::tempo::Options opts;
	opts.url = srv.url();
	opts.username = "grafana-user";
	opts.password = "glc_token";
	tracing::tempo::Backend b(opts);

	auto spans = b.trace(trace_hex);
	ASSERT_EQ(spans.size(), 2u);
	EXPECT_EQ(spans[0].span_id, root_hex);
	EXPECT_TRUE(spans[0].parent_id.empty());
	EXPECT_EQ(spans[0].service, "gateway");
	EXPECT_EQ(spans[0].attrs["resource.service.name"], "gateway");
	EXPECT_EQ(unix_nano(spans[0].start), 1'700'000'000'000'000'010LL);
	EXPECT_EQ(unix_nano(spans[0].end), 1'700'000'000'005'000'099LL);
	EXPECT_EQ(spans[1].span_id, child_hex);
	EXPECT_EQ(spans[1].parent_id, root_hex);
	EXPECT_EQ(spans[1].attrs["tokens"], "128");
}

TEST(Tempo, TraceQLSearchAndQueryHttpRoute) {
	LoopbackServer tempo_srv([](httplib::Server& s) {
		s.Get("/api/search", [](const httplib::Request& req, httplib::Response& res) {
			EXPECT_EQ(req.get_header_value("X-Scope-OrgID"), "org-1");
			EXPECT_EQ(req.get_param_value("q"),
			          "{ resource.service.name = \"trainer\" && duration > 50ms }");
			EXPECT_EQ(req.get_param_value("limit"), "15");
			EXPECT_EQ(req.get_param_value("start"), "1700000000");
			EXPECT_EQ(req.get_param_value("end"), "1700003600");
			res.set_content(R"({
				"traces": [
					{
						"traceID": "4BF92F3577B34DA6A3CE929D0E0E4736",
						"rootServiceName": "trainer",
						"rootTraceName": "step_42",
						"startTimeUnixNano": "1700000100000000555",
						"durationMs": 85,
						"spanSets": [{"spans": [{"spanID": "a1"}, {"spanID": "a2"}], "matched": 2}]
					}
				]
			})",
			                "application/json");
		});
	});

	config::Plugin cfg = config::parse<config::Plugin>("driver: tempo\noptions:\n  url: " + tempo_srv.url() +
	                                                   "\n  tenant_id: org-1\n");
	auto backend = tracing::open(cfg);
	ASSERT_NE(backend, nullptr);
	EXPECT_TRUE(backend->supports_search());

	storage::memory::Store store(storage::memory::Options{Duration(0)});
	query::Service svc(store);
	query::Handler handler(svc, backend.get(),
	                       query::HandlerOptions{query::HandlerConfig{7 * 24h, 15min, 24h, 4, 100},
	                                             query::AuthConfig{.allow_unauthenticated = true},
	                                             ratelimit::Policy{.enabled = false}, false},
	                       log::Logger::discard());
	LoopbackServer query_srv([&](httplib::Server& s) { handler.routes(s); });
	httplib::Client cli(query_srv.url());

	auto res = cli.Get(
	        "/api/v1/traces/search?q=%7B%20resource.service.name%20%3D%20%22trainer%22%20%26%26%20duration%20%3E%20"
	        "50ms%20%7D&from=1700000000&to=1700003600&limit=15");
	ASSERT_TRUE(res);
	ASSERT_EQ(res->status, 200) << res->body;
	auto j = nlohmann::json::parse(res->body);
	ASSERT_EQ(j["traces"].size(), 1u);
	EXPECT_EQ(j["traces"][0]["trace_id"], "4bf92f3577b34da6a3ce929d0e0e4736");
	EXPECT_EQ(j["traces"][0]["root_service"], "trainer");
	EXPECT_EQ(j["traces"][0]["root_name"], "step_42");
	EXPECT_EQ(j["traces"][0]["duration_ns"], 85'000'000ULL);
	EXPECT_EQ(j["traces"][0]["span_count"], 2u);
}

TEST(Interop, DistinguishesTraceStatesAcrossBackendsAndRecoversWithoutLeakingErrors) {
	const std::string trace = "4bf92f3577b34da6a3ce929d0e0e4736";
	std::atomic<int> status{503};
	LoopbackServer server([&](httplib::Server& s) {
		s.Get(R"(/(tempo|jaeger)/api/(v2/)?traces/(.*))", [&](const auto& req, auto& res) {
			res.status = status.load();
			if (res.status != 200) {
				res.set_content("sensitive diagnostic", "text/plain");
				return;
			}
			if (req.matches[1] == "tempo")
				res.set_content(
				        R"({"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":")" + trace +
				                R"(","spanId":"bb00000000000001","startTimeUnixNano":"100","endTimeUnixNano":"200"}]}]}]})",
				        "application/json");
			else
				res.set_content(
				        R"({"data":[{"traceID":")" + trace +
				                R"(","spans":[{"spanID":"bb00000000000001","startTime":1,"duration":2}]}]})",
				        "application/json");
		});
	});
	storage::memory::Store store(storage::memory::Options{Duration(0)});
	query::Service svc(store);
	tracing::tempo::Backend tempo({server.url() + "/tempo"});
	tracing::jaeger::Backend jaeger({server.url() + "/jaeger"});
	for (tracing::Backend* backend : std::array<tracing::Backend*, 2>{&tempo, &jaeger}) {
		for (const auto& [code, expected] : std::map<int, std::string>{{206, "PARTIAL"},
		                                                               {401, "PERMISSION_DENIED"},
		                                                               {403, "PERMISSION_DENIED"},
		                                                               {404, "NOT_FOUND"},
		                                                               {503, "TRACE_BACKEND_UNAVAILABLE"}}) {
			status = code;
			const auto result = query::to_json(svc.trace_report(backend, trace, {}, 10));
			EXPECT_EQ(result.value("trace_status", ""), expected);
			EXPECT_EQ(result.dump().find("sensitive"), std::string::npos);
		}
		status = 200;
		auto ok = query::to_json(svc.trace_report(backend, trace, {}, 10));
		EXPECT_EQ(ok["trace_status"], "AVAILABLE");
		auto mismatch = query::to_json(svc.trace_report(backend, std::string(32, '1'), {}, 10));
		EXPECT_EQ(mismatch["trace_status"], "PARTIAL");
		EXPECT_FALSE(mismatch.contains("spans"));
	}
}

TEST(Tempo, ValidationRejectsInvalidOptions) {
	tracing::tempo::Options bad;
	bad.url = "ftp://tempo:3200";
	EXPECT_THROW(bad.validate(), Error);

	bad.url = "http://tempo:3200";
	bad.timeout = Duration(0);
	EXPECT_THROW(bad.validate(), Error);

	bad.timeout = 5s;
	bad.token = "tok";
	bad.username = "user";
	EXPECT_THROW(bad.validate(), Error) << "cannot mix bearer token and basic auth";
}

}  // namespace
}  // namespace etrace
