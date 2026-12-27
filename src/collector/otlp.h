#pragma once

#include <httplib.h>

#include <string>
#include <vector>

#include "collector/auth.h"
#include "opentelemetry/proto/collector/trace/v1/trace_service.grpc.pb.h"
#include "platform/log.h"
#include "platform/telemetry.h"
#include "storage/storage.h"

namespace etrace::collector {

// OtlpTraceHandler ingests standard OpenTelemetry Traces over both gRPC
// (TraceService/Export on :4317) and HTTP (POST /v1/traces in binary protobuf
// or OTLP JSON) and persists them via storage::Writer.
class OtlpTraceHandler final : public opentelemetry::proto::collector::trace::v1::TraceService::Service {
public:
	OtlpTraceHandler(storage::Writer& writer, Auth auth, size_t max_spans_per_batch, telemetry::Registry& reg,
	                 log::Logger log);

	grpc::Status Export(grpc::ServerContext* ctx,
	                    const opentelemetry::proto::collector::trace::v1::ExportTraceServiceRequest* req,
	                    opentelemetry::proto::collector::trace::v1::ExportTraceServiceResponse* resp) override;

	void routes(httplib::Server& srv);

private:
	bool authorized_grpc(const grpc::ServerContext& ctx) const;
	void ingest_proto(const opentelemetry::proto::collector::trace::v1::ExportTraceServiceRequest& req);
	void ingest_json(const std::string& body);

	storage::Writer& writer_;
	Auth auth_;
	size_t max_spans_;
	log::Logger log_;
	prometheus::Family<prometheus::Counter>& batches_;
	prometheus::Counter& spans_;
};

}  // namespace etrace::collector
