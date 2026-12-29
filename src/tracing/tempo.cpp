#include "tracing/tempo.h"

#include <httplib.h>

#include <cctype>
#include <charconv>
#include <format>
#include <nlohmann/json.hpp>
#include <span>

#include "etrace/interop/tempo.pb.h"
#include "model/resource_attributes.h"
#include "opentelemetry/proto/common/v1/common.pb.h"
#include "opentelemetry/proto/trace/v1/trace.pb.h"
#include "platform/hex.h"

namespace etrace::tracing::tempo {

namespace {

constexpr size_t kMaxBody = 64 << 20;

std::string query_escape(std::string_view s) {
	return path_escape(s);
}

bool all_zero_bytes(std::string_view raw) {
	for (unsigned char c : raw) {
		if (c != 0) {
			return false;
		}
	}
	return true;
}

std::string lower_ascii(std::string s) {
	for (auto& c : s) {
		c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
	}
	return s;
}

std::string bytes_to_id_hex(std::string_view bytes, size_t width_hex) {
	if (bytes.empty() || all_zero_bytes(bytes)) {
		return "";
	}
	auto hex = hex_encode(std::span<const uint8_t>(reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size()));
	if (hex.size() < width_hex) {
		hex.insert(0, width_hex - hex.size(), '0');
	} else if (hex.size() > width_hex) {
		hex = hex.substr(hex.size() - width_hex);
	}
	return hex;
}

bool is_hex_string(std::string_view s) {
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

// Decodes an OTLP JSON spanId/traceId field which may be hex (Tempo v1/OTLP 1.1+ JSON)
// or standard base64 (older OTLP proto3 JSON mapping). Returns "" for empty/all-zero IDs.
std::string json_id_to_hex(std::string_view raw, size_t width_bytes) {
	if (raw.empty()) {
		return "";
	}
	const size_t width_hex = width_bytes * 2;
	if (raw.size() == width_hex && is_hex_string(raw)) {
		auto norm = lower_ascii(std::string(raw));
		if (norm == std::string(width_hex, '0')) {
			return "";
		}
		return norm;
	}
	if (auto decoded = base64_decode(raw); decoded && decoded->size() == width_bytes) {
		return bytes_to_id_hex(*decoded, width_hex);
	}
	if (raw.size() < width_hex && is_hex_string(raw)) {
		auto padded = std::string(width_hex - raw.size(), '0') + lower_ascii(std::string(raw));
		if (padded == std::string(width_hex, '0')) {
			return "";
		}
		return padded;
	}
	return "";
}

uint64_t parse_u64_json(const nlohmann::json& j, const char* key) {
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

std::string proto_any_to_string(const opentelemetry::proto::common::v1::AnyValue& v) {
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
			for (const auto& elem : v.array_value().values()) {
				arr.push_back(proto_any_to_string(elem));
			}
			return arr.dump();
		}
		case AnyValue::kKvlistValue: {
			nlohmann::json obj = nlohmann::json::object();
			for (const auto& kv : v.kvlist_value().values()) {
				obj[kv.key()] = proto_any_to_string(kv.value());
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

std::string json_any_to_string(const nlohmann::json& v) {
	if (!v.is_object()) {
		if (v.is_string()) {
			return v.get<std::string>();
		}
		return v.dump();
	}
	if (auto it = v.find("stringValue"); it != v.end() && it->is_string()) {
		return it->get<std::string>();
	}
	if (auto it = v.find("intValue"); it != v.end()) {
		if (it->is_string()) {
			return it->get<std::string>();
		}
		if (it->is_number_integer()) {
			return std::to_string(it->get<int64_t>());
		}
	}
	if (auto it = v.find("boolValue"); it != v.end() && it->is_boolean()) {
		return it->get<bool>() ? "true" : "false";
	}
	if (auto it = v.find("doubleValue"); it != v.end() && it->is_number()) {
		return std::format("{}", it->get<double>());
	}
	if (auto it = v.find("bytesValue"); it != v.end() && it->is_string()) {
		if (auto raw = base64_decode(it->get_ref<const std::string&>())) {
			return hex_encode(
			        std::span<const uint8_t>(reinterpret_cast<const uint8_t*>(raw->data()), raw->size()));
		}
		return it->get<std::string>();
	}
	if (auto it = v.find("arrayValue"); it != v.end() && it->is_object()) {
		nlohmann::json arr = nlohmann::json::array();
		for (const auto& elem : it->value("values", nlohmann::json::array())) {
			arr.push_back(json_any_to_string(elem));
		}
		return arr.dump();
	}
	if (auto it = v.find("kvlistValue"); it != v.end() && it->is_object()) {
		nlohmann::json obj = nlohmann::json::object();
		for (const auto& kv : it->value("values", nlohmann::json::array())) {
			if (kv.is_object()) {
				obj[kv.value("key", "")] =
				        kv.contains("value") ? json_any_to_string(kv["value"]) : std::string();
			}
		}
		return obj.dump();
	}
	return "";
}

std::vector<Span> convert_proto(const opentelemetry::proto::trace::v1::TracesData& td, const std::string& trace_id) {
	std::vector<Span> out;
	for (const auto& rs : td.resource_spans()) {
		model::ResourceAttributes attributes;
		if (rs.has_resource()) {
			for (const auto& attr : rs.resource().attributes()) {
				if (attr.value().has_string_value() &&
				    !attributes.record(attr.key(), attr.value().string_value()))
					throw PartialResponse();
			}
		}
		for (const auto& ss : rs.scope_spans()) {
			for (const auto& s : ss.spans()) {
				if (s.trace_id().size() != 16 || bytes_to_id_hex(s.trace_id(), 32) != trace_id ||
				    s.span_id().size() != 8 ||
				    (!s.parent_span_id().empty() && s.parent_span_id().size() != 8) ||
				    s.end_time_unix_nano() > INT64_MAX ||
				    s.start_time_unix_nano() > s.end_time_unix_nano())
					throw PartialResponse();
				Span sp;
				sp.span_id = bytes_to_id_hex(s.span_id(), 16);
				if (sp.span_id.empty()) {
					throw PartialResponse();
				}
				sp.parent_id = bytes_to_id_hex(s.parent_span_id(), 16);
				sp.name = s.name();
				sp.start = from_unix_nano(static_cast<int64_t>(s.start_time_unix_nano()));
				sp.end = from_unix_nano(static_cast<int64_t>(s.end_time_unix_nano()));
				for (const auto& kv : s.attributes()) {
					sp.attrs[kv.key()] = proto_any_to_string(kv.value());
				}
				attributes.attach(sp.service, sp.attrs);
				out.push_back(std::move(sp));
			}
		}
	}
	return out;
}

std::vector<Span> convert_json(const std::string& body, const std::string& trace_id) {
	nlohmann::json root = nlohmann::json::parse(body);
	if (root.contains("status") && root["status"] != 0 && root["status"] != "COMPLETE")
		throw PartialResponse();
	// Tempo v2 JSON sometimes wraps under `trace.resourceSpans`, OTLP uses `resourceSpans`,
	// and Tempo v1 uses `batches`.
	const nlohmann::json* batches = nullptr;
	if (auto it = root.find("resourceSpans"); it != root.end() && it->is_array()) {
		batches = &(*it);
	} else if (auto b = root.find("batches"); b != root.end() && b->is_array()) {
		batches = &(*b);
	} else if (auto t = root.find("trace"); t != root.end() && t->is_object()) {
		if (auto trs = t->find("resourceSpans"); trs != t->end() && trs->is_array()) {
			batches = &(*trs);
		} else if (auto nested = t->find("batches"); nested != t->end() && nested->is_array()) {
			batches = &(*nested);
		}
	}
	if (!batches) {
		throw PartialResponse();
	}

	std::vector<Span> out;
	for (const auto& rs : *batches) {
		if (!rs.is_object()) {
			throw PartialResponse();
		}
		model::ResourceAttributes attributes;
		if (auto res_it = rs.find("resource"); res_it != rs.end() && res_it->is_object()) {
			for (const auto& attr : res_it->value("attributes", nlohmann::json::array())) {
				if (attr.is_object() && attr.contains("value") &&
				    attr.at("value").contains("stringValue") &&
				    !attributes.record(attr.value("key", ""),
				                       attr.at("value").at("stringValue").get<std::string>()))
					throw PartialResponse();
			}
		}
		const nlohmann::json* scopes = nullptr;
		if (auto it = rs.find("scopeSpans"); it != rs.end() && it->is_array()) {
			scopes = &(*it);
		} else if (auto leg = rs.find("instrumentationLibrarySpans"); leg != rs.end() && leg->is_array()) {
			scopes = &(*leg);
		}
		if (!scopes) {
			throw PartialResponse();
		}
		for (const auto& ss : *scopes) {
			if (!ss.is_object() || !ss.at("spans").is_array()) {
				throw PartialResponse();
			}
			for (const auto& s : ss.value("spans", nlohmann::json::array())) {
				if (!s.is_object()) {
					throw PartialResponse();
				}
				if (s.contains("traceId") && json_id_to_hex(s.value("traceId", ""), 16) != trace_id)
					throw PartialResponse();
				Span sp;
				sp.span_id = json_id_to_hex(s.value("spanId", ""), 8);
				if (sp.span_id.empty()) {
					throw PartialResponse();
				}
				sp.parent_id = json_id_to_hex(s.value("parentSpanId", ""), 8);
				sp.name = s.value("name", "");
				const auto start = parse_u64_json(s, "startTimeUnixNano"),
				           end = parse_u64_json(s, "endTimeUnixNano");
				if (end > INT64_MAX || end < start)
					throw PartialResponse();
				sp.start = from_unix_nano(start);
				sp.end = from_unix_nano(end);
				for (const auto& kv : s.value("attributes", nlohmann::json::array())) {
					if (kv.is_object() && kv.contains("key")) {
						sp.attrs[kv.value("key", "")] =
						        kv.contains("value") ? json_any_to_string(kv["value"])
						                             : std::string();
					}
				}
				attributes.attach(sp.service, sp.attrs);
				out.push_back(std::move(sp));
			}
		}
	}
	return out;
}

bool looks_like_json(std::string_view content_type, std::string_view body) {
	auto ct = lower_ascii(std::string(content_type));
	if (ct.find("json") != std::string::npos) {
		return true;
	}
	if (ct.find("protobuf") != std::string::npos || ct.find("octet-stream") != std::string::npos) {
		return false;
	}
	for (unsigned char c : body) {
		if (!std::isspace(c)) {
			return c == '{';
		}
	}
	return false;
}

}  // namespace

void Options::validate() const {
	if (!parse_http_url(url) || url.find_first_of("\r\n?#") != std::string::npos) {
		throw Error("tempo: url must be an http(s) URL");
	}
	if (token.find_first_of("\r\n") != std::string::npos || tenant_id.find_first_of("\r\n") != std::string::npos)
		throw Error("invalid Tempo header");
	if (timeout < 1ms || timeout > 5min) {
		throw Error("tempo: timeout must be within 1ms and 5m");
	}
	if (!token.empty() && (!username.empty() || !password.empty())) {
		throw Error("tempo: token and basic auth cannot both be configured");
	}
	if (username.empty() && !password.empty()) {
		throw Error("tempo: username is required when password is set");
	}
}

void decode_fields(config::Fields& f, Options& o) {
	f("url", o.url)("timeout", o.timeout)("tenant_id", o.tenant_id)("token", o.token)("username", o.username)(
	        "password", o.password);
}

Backend::Backend(Options o) : opts_(std::move(o)) {
	opts_.validate();
	base_ = parse_http_url(opts_.url).value();
}

std::vector<Span> Backend::trace(const std::string& trace_id) {
	httplib::Client cli(base_.origin());
	auto usecs = std::chrono::duration_cast<std::chrono::microseconds>(opts_.timeout);
	cli.set_max_timeout(opts_.timeout);
	cli.set_connection_timeout(usecs);
	cli.set_read_timeout(usecs);
	cli.set_write_timeout(usecs);
	if (!opts_.username.empty()) {
		cli.set_basic_auth(opts_.username, opts_.password);
	}

	httplib::Headers headers{{"Accept", "application/protobuf, application/json;q=0.9"}};
	if (!opts_.tenant_id.empty()) {
		headers.emplace("X-Scope-OrgID", opts_.tenant_id);
	}
	if (!opts_.token.empty()) {
		headers.emplace("Authorization", "Bearer " + opts_.token);
	}

	auto fetch = [&](const std::string& endpoint, std::string& out_body, std::string& out_ct) -> int {
		out_body.clear();
		out_ct.clear();
		bool too_large = false;
		auto res = cli.Get(
		        endpoint, headers,
		        [&](const httplib::Response& response) {
			        out_ct = response.get_header_value("Content-Type");
			        return true;
		        },
		        [&](const char* data, size_t n) {
			        if (out_body.size() + n > kMaxBody) {
				        too_large = true;
				        return false;
			        }
			        out_body.append(data, n);
			        return true;
		        });
		if (too_large) {
			throw Error("tempo: response exceeds 64MiB");
		}
		if (!res) {
			throw Error(std::format("tempo: {}", httplib::to_string(res.error())));
		}
		return res->status;
	};

	const auto escaped = path_escape(trace_id);
	std::string body, content_type;
	int status = fetch(base_.path + "/api/v2/traces/" + escaped, body, content_type);
	if (status == 404 || status == 405) {
		status = fetch(base_.path + "/api/traces/" + escaped, body, content_type);
	}
	check_http_status(status);
	std::vector<Span> spans;
	if (looks_like_json(content_type, body)) {
		try {
			spans = convert_json(body, trace_id);
		} catch (const nlohmann::json::exception&) {
			throw PartialResponse();
		}
	} else {
		interop::tempo::TraceResponse response;
		if (!response.ParseFromString(body) || response.status() || !response.message().empty())
			throw PartialResponse();
		opentelemetry::proto::trace::v1::TracesData td;
		if (!response.has_metrics() && td.ParseFromString(body))
			spans = convert_proto(td, trace_id);
		if (spans.empty()) {
			if (!td.ParseFromString(response.trace()))
				throw PartialResponse();
			spans = convert_proto(td, trace_id);
		}
	}
	if (spans.empty())
		throw NotFound();
	return spans;
}

std::vector<TraceSummary> Backend::search(const SearchQuery& q) {
	httplib::Client cli(base_.origin());
	auto usecs = std::chrono::duration_cast<std::chrono::microseconds>(opts_.timeout);
	cli.set_max_timeout(opts_.timeout);
	cli.set_connection_timeout(usecs);
	cli.set_read_timeout(usecs);
	cli.set_write_timeout(usecs);
	if (!opts_.username.empty()) {
		cli.set_basic_auth(opts_.username, opts_.password);
	}

	httplib::Headers headers{{"Accept", "application/json"}};
	if (!opts_.tenant_id.empty()) {
		headers.emplace("X-Scope-OrgID", opts_.tenant_id);
	}
	if (!opts_.token.empty()) {
		headers.emplace("Authorization", "Bearer " + opts_.token);
	}

	std::string traceql = q.query;
	if (traceql.empty() && (!q.service.empty() || !q.operation.empty())) {
		auto escape_lit = [](std::string_view v) {
			std::string out;
			for (char c : v) {
				if (c == '\\' || c == '"') {
					out += '\\';
				}
				out += c;
			}
			return out;
		};
		std::vector<std::string> exprs;
		if (!q.service.empty()) {
			exprs.push_back(std::format("resource.service.name = \"{}\"", escape_lit(q.service)));
		}
		if (!q.operation.empty()) {
			exprs.push_back(std::format("name = \"{}\"", escape_lit(q.operation)));
		}
		traceql = "{ " + exprs[0] + (exprs.size() > 1 ? " && " + exprs[1] : "") + " }";
	}

	std::vector<std::string> params;
	if (!traceql.empty()) {
		params.push_back("q=" + query_escape(traceql));
	}
	if (q.start != Time{}) {
		params.push_back(std::format("start={}", unix_nano(q.start) / 1'000'000'000LL));
	}
	if (q.end != Time{}) {
		params.push_back(std::format("end={}", unix_nano(q.end) / 1'000'000'000LL));
	}
	if (q.min_duration > Duration(0)) {
		params.push_back("minDuration=" + query_escape(format_duration(q.min_duration)));
	}
	if (q.max_duration > Duration(0)) {
		params.push_back("maxDuration=" + query_escape(format_duration(q.max_duration)));
	}
	const int limit = std::clamp(q.limit > 0 ? q.limit : 20, 1, 1000);
	params.push_back(std::format("limit={}", limit));

	std::string path = base_.path + "/api/search";
	for (size_t i = 0; i < params.size(); ++i) {
		path += (i == 0 ? "?" : "&") + params[i];
	}

	std::string body;
	bool too_large = false;
	auto res = cli.Get(path, headers, [&](const char* data, size_t n) {
		if (body.size() + n > kMaxBody) {
			too_large = true;
			return false;
		}
		body.append(data, n);
		return true;
	});
	if (too_large) {
		throw Error("tempo: search response exceeds 64MiB");
	}
	if (!res) {
		throw Error(std::format("tempo: {}", httplib::to_string(res.error())));
	}
	check_http_status(res->status);

	nlohmann::json root;
	try {
		root = nlohmann::json::parse(body);
	} catch (const nlohmann::json::exception&) {
		throw PartialResponse();
	}

	std::vector<TraceSummary> out;
	for (const auto& t : root.value("traces", nlohmann::json::array())) {
		if (!t.is_object()) {
			continue;
		}
		TraceSummary ts;
		ts.trace_id = json_id_to_hex(t.value("traceID", ""), 16);
		if (ts.trace_id.empty()) {
			continue;
		}
		ts.root_service = t.value("rootServiceName", "");
		ts.root_name = t.value("rootTraceName", "");
		ts.start = from_unix_nano(static_cast<int64_t>(parse_u64_json(t, "startTimeUnixNano")));
		if (uint64_t d_ns = parse_u64_json(t, "durationNanos"); d_ns != 0) {
			ts.duration_ns = d_ns;
		} else {
			ts.duration_ns = parse_u64_json(t, "durationMs") * 1'000'000ULL;
		}
		auto count_set = [&](const nlohmann::json& ss) {
			if (!ss.is_object()) {
				return;
			}
			if (uint64_t m = parse_u64_json(ss, "matched"); m > 0) {
				ts.span_count += static_cast<uint32_t>(m);
			} else if (auto sp = ss.find("spans"); sp != ss.end() && sp->is_array()) {
				ts.span_count += static_cast<uint32_t>(sp->size());
			}
		};
		if (auto sets = t.find("spanSets"); sets != t.end() && sets->is_array()) {
			for (const auto& ss : *sets) {
				count_set(ss);
			}
		} else if (auto single = t.find("spanSet"); single != t.end()) {
			count_set(*single);
		}
		out.push_back(std::move(ts));
	}
	return out;
}

}  // namespace etrace::tracing::tempo
