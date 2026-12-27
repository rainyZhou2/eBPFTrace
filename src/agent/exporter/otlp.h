#pragma once

#include <map>
#include <memory>
#include <string>

#include "agent/plugin.h"
#include "opentelemetry/proto/collector/profiles/v1development/profiles_service.grpc.pb.h"
#include "opentelemetry/proto/collector/trace/v1/trace_service.grpc.pb.h"
#include "platform/grpc.h"
#include "platform/url.h"

namespace etrace::agent::otlp {

struct Options {
	// "grpc" (default) or "http_protobuf".
	std::string protocol = "grpc";
	// gRPC target (e.g. "dns:///otel-collector:4317") when protocol == "grpc".
	std::string target;
	// HTTP base URL (e.g. "https://otel-collector:4318") when protocol == "http_protobuf".
	std::string url;
	std::string service_name = "etrace";
	std::string tenant_id;
	std::string token;
	std::string username;
	std::string password;
	std::map<std::string, std::string> headers;
	tls::Config tls;
	int max_send_msg_bytes = 16 << 20;
	Duration keepalive_time = 30s;
	Duration timeout = 10s;
	bool export_profiles = true;
	bool export_spans = true;
	Duration min_span_duration{0};

	void validate() const;
	grpcx::ClientConfig grpc_client_config() const;
};

void decode_fields(config::Fields& f, Options& o);

// Exporter converts eTrace batches into standard OpenTelemetry Signals:
// 1. OTLP Profiles (v1development) with dictionary deduplication, separated
//    off_cpu / gpu_wait sample types, and trace/span Link correlation.
// 2. OTLP Traces (v1) emitting deterministic child Spans under the active
//    parent request Span for waits >= min_span_duration, plus Span Links to
//    traced waker hops.
class Exporter : public agent::Exporter {
public:
	explicit Exporter(Options o);

	void export_batch(std::stop_token st, const model::Batch& b) override;

	opentelemetry::proto::collector::profiles::v1development::ExportProfilesServiceRequest build_profiles(
	        const model::Batch& b) const;
	opentelemetry::proto::collector::trace::v1::ExportTraceServiceRequest build_traces(const model::Batch& b) const;

private:
	void export_grpc(
	        std::stop_token st,
	        const opentelemetry::proto::collector::profiles::v1development::ExportProfilesServiceRequest* profiles,
	        const opentelemetry::proto::collector::trace::v1::ExportTraceServiceRequest* traces);
	void export_http(
	        const opentelemetry::proto::collector::profiles::v1development::ExportProfilesServiceRequest* profiles,
	        const opentelemetry::proto::collector::trace::v1::ExportTraceServiceRequest* traces);

	Options opts_;
	std::optional<HttpUrl> http_base_;
	std::shared_ptr<grpc::Channel> channel_;
	std::unique_ptr<opentelemetry::proto::collector::profiles::v1development::ProfilesService::Stub> profiles_stub_;
	std::unique_ptr<opentelemetry::proto::collector::trace::v1::TraceService::Stub> traces_stub_;
};

}  // namespace etrace::agent::otlp
