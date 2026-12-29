#include "collector/otlp.h"

#include <cctype>
#include <charconv>
#include <format>
#include <nlohmann/json.hpp>
#include <span>

#include "collector/service.h"
#include "opentelemetry/proto/common/v1/common.pb.h"
#include "opentelemetry/proto/trace/v1/trace.pb.h"
#include "platform/digest.h"
#include "platform/hex.h"
#include "platform/http.h"
#include "platform/url.h"

namespace etrace::collector {

namespace {

bool all_zero(std::string_view raw) {
	for (unsigned char c : raw) {
		if (c != 0) {
			return false;
		}
	}
	return true;
}

std::string lower_str(std::string_view s) {
	std::string out(s);
	for (auto& c : out) {
		c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
	}
	return out;
}

std::string bytes_to_hex_id(std::string_view bytes, size_t width_bytes) {
	if (bytes.size() != width_bytes || all_zero(bytes)) {
		return "";
	}
	return hex_encode(std::span<const uint8_t>(reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size()));
}

bool is_hex(std::string_view s) {
	if (s.empty()) {
		return false;
	}
	for (unsigned char c : s) {
		if (!std::isxdigit(c)) {
			return false;
		}
	}
	return true;
}

std::string json_id_hex(std::string_view raw, size_t width_bytes) {
	if (raw.empty()) {
		return "";
	}
	const size_t width_hex = width_bytes * 2;
	if (raw.size() == width_hex && is_hex(raw)) {
		auto norm = lower_str(raw);
		return norm == std::string(width_hex, '0') ? "" : norm;
	}
	if (auto decoded = base64_decode(raw); decoded && decoded->size() == width_bytes) {
		return bytes_to_hex_id(*decoded, width_bytes);
	}
	return "";
}

uint64_t json_u64(const nlohmann::json& j, const char* key) {
	auto it = j.find(key);
	if (it == j.end() || it->is_null()) {
		return 0;
	}
	if (it->is_number_unsigned()) {
		return it->get<uint64_t>();
	}
	if (it->is_number_integer()) {
		auto v = it->get<int64_t>();
		return v > 0 ? static_cast<uint64_t>(v) : 0;
	}
	if (it->is_string()) {
		const auto& s = it->get_ref<const std::string&>();
		uint64_t out = 0;
		auto [p, ec] = std::from_chars(s.data(), s.data() + s.size(), out);
		if (ec == std::errc() && p == s.data() + s.size()) {
			return out;
		}
	}
	return 0;
}

std::string any_value_to_str(const opentelemetry::proto::common::v1::AnyValue& v) {
	using opentelemetry::proto::common::v1::AnyValue;
	switch (v.value_case()) {
		case AnyValue::kStringValue:
			return v.string_value();
		case AnyValue::kBoolValue:
			return v.bool_value() ? "true" : "false";
		case AnyValue::kIntValue:
			return std::to_string(v.int_value());
		case AnyValue::kDoubleValue:
			return std::format("{}", v.double_value());
		case AnyValue::kBytesValue: {
			const auto& b = v.bytes_value();
			return hex_encode(
			        std::span<const uint8_t>(reinterpret_cast<const uint8_t*>(b.data()), b.size()));
		}
		case AnyValue::kArrayValue: {
			nlohmann::json arr = nlohmann::json::array();
			for (const auto& e : v.array_value().values()) {
				arr.push_back(any_value_to_str(e));
			}
			return arr.dump();
		}
		case AnyValue::kKvlistValue: {
			nlohmann::json obj = nlohmann::json::object();
			for (const auto& kv : v.kvlist_value().values()) {
				obj[kv.key()] = any_value_to_str(kv.value());
			}
			return obj.dump();
		}
		case AnyValue::kStringValueStrindex:
			return std::to_string(v.string_value_strindex());
		case AnyValue::VALUE_NOT_SET:
			return "";
	}
	return "";
}

std::string json_any_str(const nlohmann::json& v) {
	if (!v.is_object()) {
		return v.is_string() ? v.get<std::string>() : v.dump();
	}
	if (auto it = v.find("stringValue"); it != v.end() && it->is_string()) {
		return it->get<std::string>();
	}
	if (auto it = v.find("intValue"); it != v.end()) {
		if (it->is_string())
			return it->get<std::string>();
		if (it->is_number_integer())
			return std::to_string(it->get<int64_t>());
	}
	if (auto it = v.find("boolValue"); it != v.end() && it->is_boolean()) {
		return it->get<bool>() ? "true" : "false";
	}
	if (auto it = v.find("doubleValue"); it != v.end() && it->is_number()) {
		return std::format("{}", it->get<double>());
	}
	return v.dump();
}

}  // namespace

OtlpTraceHandler::OtlpTraceHandler(storage::Writer& writer, Auth auth, size_t max_spans_per_batch,
                                   telemetry::Registry& reg, log::Logger log)
    : writer_(writer),
      auth_(std::move(auth)),
      max_spans_(max_spans_per_batch),
      log_(std::move(log)),
      batches_(reg.counter_family("etrace_collector_otlp_batches_total")),
      spans_(reg.counter("etrace_collector_spans_total")) {}

bool OtlpTraceHandler::authorized_grpc(const grpc::ServerContext& ctx) const {
	if (auth_.anonymous()) {
		return true;
	}
	auto range = ctx.client_metadata().equal_range("authorization");
	for (auto it = range.first; it != range.second; ++it) {
		if (auth_.authorize(std::string_view(it->second.data(), it->second.size()))) {
			return true;
		}
	}
	return false;
}

namespace {
using ResourceAttributes = std::map<std::string, std::string>;
void record_resource(ResourceAttributes& attributes, const std::string& name, const std::string& value) {
	if (name == "service.name" || name == "service.namespace" || name == "service.instance.id" ||
	    name == "service.version" || name == "host.name" || name == "k8s.pod.uid" || name == "k8s.namespace.name" ||
	    name == "k8s.pod.name" || name == "k8s.container.name" || name == "container.id" ||
	    name == "etrace.provider" || name == "etrace.conversion.version" || name == "etrace.evidence.kind") {
		const auto [entry, inserted] = attributes.emplace("resource." + name, value);
		if (!inserted && entry->second != value)
			throw InvalidBatch("conflicting OTLP resource attribute");
	}
}
void attach_resource(storage::TraceSpan& span, const ResourceAttributes& attrs) {
	if (auto service = attrs.find("resource.service.name"); service != attrs.end())
		span.service = service->second;
	for (const auto& [k, v] : attrs)
		span.attrs.insert_or_assign(k, v);
}
}  // namespace

void OtlpTraceHandler::ingest_proto(const opentelemetry::proto::collector::trace::v1::ExportTraceServiceRequest& req) {
	std::vector<storage::TraceSpan> out;
	for (const auto& rs : req.resource_spans()) {
		ResourceAttributes attributes;
		if (rs.has_resource()) {
			for (const auto& attr : rs.resource().attributes()) {
				if (attr.value().has_string_value())
					record_resource(attributes, attr.key(), attr.value().string_value());
			}
		}
		for (const auto& ss : rs.scope_spans()) {
			for (const auto& s : ss.spans()) {
				if (max_spans_ > 0 && out.size() >= max_spans_) {
					throw InvalidBatch("too many spans");
				}
				auto tid = bytes_to_hex_id(s.trace_id(), 16);
				auto sid = bytes_to_hex_id(s.span_id(), 8);
				if (tid.empty() || sid.empty()) {
					throw InvalidBatch("span requires valid 16-byte trace_id and 8-byte span_id");
				}
				storage::TraceSpan sp;
				sp.trace_id = std::move(tid);
				sp.span_id = std::move(sid);
				if (!s.parent_span_id().empty() && !all_zero(s.parent_span_id())) {
					sp.parent_id = bytes_to_hex_id(s.parent_span_id(), 8);
					if (sp.parent_id.empty()) {
						throw InvalidBatch("invalid parent_span_id length");
					}
				}
				sp.name = s.name();
				sp.start = from_unix_nano(static_cast<int64_t>(s.start_time_unix_nano()));
				sp.end = from_unix_nano(static_cast<int64_t>(
				        std::max(s.start_time_unix_nano(), s.end_time_unix_nano())));
				for (const auto& kv : s.attributes()) {
					sp.attrs[kv.key()] = any_value_to_str(kv.value());
				}
				attach_resource(sp, attributes);
				out.push_back(std::move(sp));
			}
		}
	}
	if (out.empty()) {
		return;
	}
	std::string raw;
	req.SerializeToString(&raw);
	writer_.write_spans("otlp-" + sha256_hex(raw), out);
	batches_.Add({{"result", "ok"}}).Increment();
	spans_.Increment(static_cast<double>(out.size()));
}

void OtlpTraceHandler::ingest_json(const std::string& body) {
	nlohmann::json root;
	try {
		root = nlohmann::json::parse(body);
	} catch (const nlohmann::json::exception& e) {
		throw InvalidBatch(std::format("invalid OTLP JSON: {}", e.what()));
	}
	auto rs_it = root.find("resourceSpans");
	if (rs_it == root.end() || !rs_it->is_array()) {
		return;
	}
	std::vector<storage::TraceSpan> out;
	for (const auto& rs : *rs_it) {
		if (!rs.is_object()) {
			continue;
		}
		ResourceAttributes attributes;
		if (auto r = rs.find("resource"); r != rs.end() && r->is_object()) {
			for (const auto& kv : r->value("attributes", nlohmann::json::array())) {
				if (kv.is_object() && kv.contains("value") && kv["value"].is_object() &&
				    kv["value"].contains("stringValue"))
					record_resource(attributes, kv.value("key", ""),
					                kv["value"].at("stringValue").get<std::string>());
			}
		}
		for (const auto& ss : rs.value("scopeSpans", nlohmann::json::array())) {
			if (!ss.is_object()) {
				continue;
			}
			for (const auto& s : ss.value("spans", nlohmann::json::array())) {
				if (!s.is_object()) {
					continue;
				}
				if (max_spans_ > 0 && out.size() >= max_spans_) {
					throw InvalidBatch("too many spans");
				}
				auto tid = json_id_hex(s.value("traceId", ""), 16);
				auto sid = json_id_hex(s.value("spanId", ""), 8);
				if (tid.empty() || sid.empty()) {
					throw InvalidBatch("span requires valid traceId and spanId");
				}
				storage::TraceSpan sp;
				sp.trace_id = std::move(tid);
				sp.span_id = std::move(sid);
				sp.parent_id = json_id_hex(s.value("parentSpanId", ""), 8);
				sp.name = s.value("name", "");
				const uint64_t start_ns = json_u64(s, "startTimeUnixNano");
				const uint64_t end_ns = std::max(start_ns, json_u64(s, "endTimeUnixNano"));
				sp.start = from_unix_nano(static_cast<int64_t>(start_ns));
				sp.end = from_unix_nano(static_cast<int64_t>(end_ns));
				for (const auto& kv : s.value("attributes", nlohmann::json::array())) {
					if (kv.is_object() && kv.contains("key")) {
						sp.attrs[kv.value("key", "")] = kv.contains("value")
						                                        ? json_any_str(kv["value"])
						                                        : std::string();
					}
				}
				attach_resource(sp, attributes);
				out.push_back(std::move(sp));
			}
		}
	}
	if (out.empty()) {
		return;
	}
	writer_.write_spans("otlp-json-" + sha256_hex(body), out);
	batches_.Add({{"result", "ok"}}).Increment();
	spans_.Increment(static_cast<double>(out.size()));
}

grpc::Status OtlpTraceHandler::Export(grpc::ServerContext* ctx,
                                      const opentelemetry::proto::collector::trace::v1::ExportTraceServiceRequest* req,
                                      opentelemetry::proto::collector::trace::v1::ExportTraceServiceResponse*) {
	if (!authorized_grpc(*ctx)) {
		return {grpc::StatusCode::UNAUTHENTICATED, "invalid token"};
	}
	if (ctx->IsCancelled()) {
		return {grpc::StatusCode::CANCELLED, "context canceled"};
	}
	try {
		ingest_proto(*req);
		return grpc::Status::OK;
	} catch (const InvalidBatch& e) {
		batches_.Add({{"result", "invalid"}}).Increment();
		return {grpc::StatusCode::INVALID_ARGUMENT, e.what()};
	} catch (const std::exception& e) {
		batches_.Add({{"result", "error"}}).Increment();
		log_.warn("write otlp spans failed", {{"err", e}});
		return {grpc::StatusCode::UNAVAILABLE, "storage unavailable"};
	}
}

void OtlpTraceHandler::routes(httplib::Server& srv) {
	srv.Post("/v1/traces", [this](const httplib::Request& req, httplib::Response& res) {
		if (!auth_.anonymous()) {
			if (req.get_header_value_count("Authorization") != 1 ||
			    !auth_.authorize(req.get_header_value("Authorization"))) {
				http::write_json(res, 401, R"({"error":"unauthorized"})");
				return;
			}
		}
		try {
			auto ct = lower_str(req.get_header_value("Content-Type"));
			if (ct.find("json") != std::string::npos) {
				ingest_json(req.body);
				http::write_json(res, 200, R"({})");
				return;
			}
			opentelemetry::proto::collector::trace::v1::ExportTraceServiceRequest parsed;
			if (!parsed.ParseFromString(req.body)) {
				throw InvalidBatch("cannot decode ExportTraceServiceRequest protobuf");
			}
			ingest_proto(parsed);
			opentelemetry::proto::collector::trace::v1::ExportTraceServiceResponse out;
			res.status = 200;
			res.set_content(out.SerializeAsString(), "application/x-protobuf");
		} catch (const InvalidBatch& e) {
			batches_.Add({{"result", "invalid"}}).Increment();
			http::write_json(res, 400, nlohmann::json{{"error", e.what()}}.dump());
		} catch (const std::exception& e) {
			batches_.Add({{"result", "error"}}).Increment();
			log_.warn("write http otlp spans failed", {{"err", e}});
			http::write_json(res, 503, R"({"error":"storage unavailable"})");
		}
	});
}

}  // namespace etrace::collector
