#include <gtest/gtest.h>
#include <httplib.h>
#include <algorithm>
#include <atomic>
#include <set>
#include <thread>
#include "agent/exporter/otlp.h"
#include "agent/exporter/pyroscope.h"
#include "query/service.h"
#include "storage/memory/memory.h"
#include "tracing/jaeger.h"
#include "tracing/tempo.h"

namespace etrace {
namespace {
constexpr auto trace_id = "4bf92f3577b34da6a3ce929d0e0e4736";
constexpr auto span_id = "00f067aa0ba902b7";

model::Batch capture() {
	model::Batch batch;
	batch.id = "wait-01";
	batch.resource.node = "worker";
	batch.resource.agent_id = "worker-01";
	batch.resource.agent_version = "1.0.0";
	batch.window_end = now() - 10ms;
	batch.window_start = batch.window_end - 1s;
	auto& event = batch.events.emplace_back();
	event.reason = model::OffCPUReason::blocked;
	event.start = batch.window_start + 100ms;
	event.end = event.start + 40ms;
	event.trace = *model::parse_trace_context(trace_id, span_id);
	event.task.pid = 11;
	event.task.tid = 17;
	event.task.comm = "inference";
	event.stack.push_back({.function = "blocked_on_input"});
	batch.offcpu.push_back({event.task, event.stack, {}, 40'000'000, 1, event.reason});
	return batch;
}

bool eventually(const std::function<bool()>& ready) {
	const auto deadline = std::chrono::steady_clock::now() + 45s;
	do {
		if (ready())
			return true;
		std::this_thread::sleep_for(300ms);
	} while (std::chrono::steady_clock::now() < deadline);
	return false;
}

void await_backend(httplib::Client& cli, const char* path) {
	cli.set_connection_timeout(1s);
	cli.set_read_timeout(2s);
	cli.set_write_timeout(2s);
	ASSERT_TRUE(eventually([&] {
		const auto res = cli.Get(path);
		return res && res->status == 200;
	}));
}

class TraceGateway {
public:
	explicit TraceGateway(int origin) {
		server_.Get(R"(/api/(v2/)?traces/([0-9a-f]{32}))", [this, origin](const auto& req, auto& res) {
			httplib::Client client("127.0.0.1", origin);
			client.set_max_timeout(2s);
			auto reply = client.Get(req.path, httplib::Headers{{"Accept", req.get_header_value("Accept")}});
			if (!reply) {
				res.status = 502;
				return;
			}
			const auto override_status = status.load();
			res.status = override_status && reply->status == 200 ? override_status : reply->status;
			res.set_content(reply->body, reply->get_header_value("Content-Type"));
		});
		port_ = server_.bind_to_any_port("127.0.0.1");
		if (port_ <= 0)
			throw Error("cannot bind trace gateway");
		listen();
	}
	~TraceGateway() { disconnect(); }
	void disconnect() {
		server_.stop();
		if (listener_.joinable())
			listener_.join();
	}
	void reconnect() {
		if (!server_.bind_to_port("127.0.0.1", port_))
			throw Error("cannot rebind trace gateway");
		listen();
	}
	std::string url() const { return "http://127.0.0.1:" + std::to_string(port_); }
	std::atomic<int> status{0};

private:
	void listen() {
		listener_ = std::jthread([this] { server_.listen_after_bind(); });
		server_.wait_until_ready();
	}
	int port_;
	httplib::Server server_;
	std::jthread listener_;
};

void correlate(tracing::Backend& backend, TraceGateway& gateway) {
	const auto batch = capture();
	const auto& context = batch.events.front().trace;
	opentelemetry::proto::collector::trace::v1::ExportTraceServiceRequest root;
	auto* resource = root.add_resource_spans();
	auto* service = resource->mutable_resource()->add_attributes();
	service->set_key("service.name");
	service->mutable_value()->set_string_value("inference-api");
	auto* span = resource->add_scope_spans()->add_spans();
	span->set_trace_id(context.trace_id.data(), context.trace_id.size());
	span->set_span_id(context.span_id.data(), context.span_id.size());
	span->set_name("inference");
	span->set_start_time_unix_nano(unix_nano(batch.window_start));
	span->set_end_time_unix_nano(unix_nano(batch.window_end));
	httplib::Client client("127.0.0.1", 4318);
	client.set_max_timeout(3s);
	auto res = client.Post("/v1/traces", root.SerializeAsString(), "application/x-protobuf");
	ASSERT_TRUE(res);
	ASSERT_EQ(res->status, 200);
	agent::otlp::Options opts;
	opts.protocol = "http_protobuf";
	opts.url = "http://127.0.0.1:4318";
	opts.export_profiles = false;
	agent::otlp::Exporter(opts).export_batch({}, batch);
	storage::memory::Store store(storage::memory::Options{Duration(0)});
	store.write_batch(batch);
	query::Service svc(store);
	query::TraceReport report;
	ASSERT_TRUE(eventually([&] {
		report = svc.trace_report(&backend, trace_id, {}, 10);
		return report.spans.size() == 2;
	})) << query::to_json(report).dump();
	EXPECT_EQ(report.correlation, query::CorrelationStatus::linked);
	EXPECT_EQ(report.offcpu_total_ns, 40'000'000u);
	for (const auto& s : report.spans) {
		if (s.span.span_id == span_id) {
			EXPECT_EQ(s.span.service, "inference-api");
			EXPECT_EQ(s.span.name, "inference");
			ASSERT_EQ(s.events.size(), 1u);
			EXPECT_EQ(s.events.front().tid, 17u);
		} else {
			EXPECT_EQ(s.span.parent_id, span_id);
			EXPECT_EQ(s.duration_ns, 40'000'000u);
			EXPECT_EQ(s.span.service, opts.service_name);
			EXPECT_EQ(s.span.attrs.at("resource.etrace.provider"), "etrace.offcpu");
			EXPECT_EQ(s.span.attrs.at("resource.etrace.conversion.version"), "1");
			EXPECT_EQ(s.span.attrs.at("resource.etrace.evidence.kind"), "observation");
		}
	}
	for (auto [status, expected] :
	     {std::pair{206, query::TraceStatus::partial}, std::pair{403, query::TraceStatus::denied}}) {
		gateway.status = status;
		auto limited = svc.trace_report(&backend, trace_id, {}, 10);
		EXPECT_EQ(limited.trace_status, expected);
		EXPECT_TRUE(limited.spans.empty());
		EXPECT_EQ(limited.profile_status, query::ProfileStatus::available);
		EXPECT_EQ(limited.unattributed.size(), 1u);
	}
	gateway.disconnect();
	EXPECT_EQ(svc.trace_report(&backend, trace_id, {}, 10).trace_status, query::TraceStatus::unavailable);
	gateway.status = 0;
	gateway.reconnect();
	EXPECT_EQ(svc.trace_report(&backend, trace_id, {}, 10).correlation, query::CorrelationStatus::linked);
}

TEST(External, Jaeger) {
	httplib::Client health("127.0.0.1", 14269);
	ASSERT_NO_FATAL_FAILURE(await_backend(health, "/"));
	tracing::jaeger::Options opts;
	TraceGateway gateway(16686);
	opts.url = gateway.url();
	tracing::jaeger::Backend backend(opts);
	correlate(backend, gateway);
}

TEST(External, Tempo) {
	httplib::Client health("127.0.0.1", 3200);
	ASSERT_NO_FATAL_FAILURE(await_backend(health, "/ready"));
	tracing::tempo::Options opts;
	TraceGateway gateway(3200);
	opts.url = gateway.url();
	tracing::tempo::Backend backend(opts);
	correlate(backend, gateway);
}

TEST(External, Pyroscope) {
	httplib::Client client("127.0.0.1", 4040);
	ASSERT_NO_FATAL_FAILURE(await_backend(client, "/ready"));
	const auto batch = capture();
	agent::pyroscope::Options push;
	push.url = "http://127.0.0.1:4040";
	push.service_name = "etrace-push";
	agent::pyroscope::Exporter(push).export_batch({}, batch);
	agent::otlp::Options opts;
	opts.protocol = "http_protobuf";
	opts.url = push.url;
	opts.service_name = "etrace-otlp";
	opts.export_spans = false;
	agent::otlp::Exporter(opts).export_batch({}, batch);
	std::vector<std::string> labels;
	ASSERT_TRUE(eventually([&] {
		const nlohmann::json range = {{"name", "service_name"},
		                              {"start", unix_nano(batch.window_start - 1min) / 1000000},
		                              {"end", unix_nano(now() + 1s) / 1000000}};
		auto res = client.Post("/querier.v1.QuerierService/LabelValues", range.dump(), "application/json");
		if (!res || res->status != 200)
			return false;
		labels = nlohmann::json::parse(res->body).value("names", std::vector<std::string>{});
		return std::ranges::find(labels, push.service_name) != labels.end() &&
		       std::ranges::find(labels, opts.service_name) != labels.end();
	})) << nlohmann::json(labels).dump();

	const nlohmann::json window = {{"start", unix_nano(batch.window_start - 1min) / 1000000},
	                               {"end", unix_nano(now() + 1s) / 1000000}};
	auto types = client.Post("/querier.v1.QuerierService/ProfileTypes", window.dump(), "application/json");
	ASSERT_TRUE(types);
	ASSERT_EQ(types->status, 200);
	const auto profiles = nlohmann::json::parse(types->body).at("profileTypes");
	for (const auto& service : {push.service_name, opts.service_name}) {
		std::set<std::string> matched;
		const std::set<std::string> expected{"off_cpu",
		                                     service == push.service_name ? "waits" : "off_cpu_event"};
		for (const auto& type : profiles) {
			const auto id = type.at("ID").get<std::string>();
			const auto sample = type.at("sampleType").get<std::string>();
			if (!expected.contains(sample))
				continue;
			auto request = window;
			request["profileTypeID"] = id;
			request["labelSelector"] = "{service_name=\"" + service + "\"}";
			auto tree = client.Post("/querier.v1.QuerierService/SelectMergeStacktraces", request.dump(),
			                        "application/json");
			ASSERT_TRUE(tree);
			ASSERT_EQ(tree->status, 200) << request.dump();
			const auto flame =
			        nlohmann::json::parse(tree->body).value("flamegraph", nlohmann::json::object());
			auto names = flame.value("names", std::vector<std::string>{});
			if (std::ranges::find(names, "blocked_on_input") != names.end()) {
				matched.insert(sample);
				EXPECT_EQ(type.at("sampleUnit"), sample == "waits" ? "count" : "nanoseconds");
				EXPECT_EQ(flame.at("total"), sample == "waits" ? "1" : "40000000") << request.dump();
			}
		}
		EXPECT_EQ(matched, expected) << service << " " << profiles.dump();
	}
}
}  // namespace
}  // namespace etrace
