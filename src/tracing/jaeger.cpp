#include "tracing/jaeger.h"

#include <httplib.h>

#include <format>
#include <nlohmann/json.hpp>
#include "model/resource_attributes.h"
#include "platform/hex.h"

namespace etrace::tracing::jaeger {

namespace {

constexpr size_t kMaxBody = 64 << 20;

std::string normalize_id(std::string id, size_t width) {
	for (auto& c : id) {
		c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
	}
	if (id.empty() || id.size() > width || !is_lower_hex(id, id.size()) ||
	    id.find_first_not_of('0') == std::string::npos)
		throw PartialResponse();
	if (id.size() < width) {
		id.insert(0, width - id.size(), '0');
	}
	return id;
}

std::string tag_value(const nlohmann::json& v) {
	if (v.is_string()) {
		return v.get<std::string>();
	}
	if (v.is_number_float()) {
		return std::format("{}", v.get<double>());
	}
	if (v.is_null()) {
		return "<nil>";
	}
	return v.dump();
}

std::vector<Span> convert(const nlohmann::json& data, const std::string& trace_id) {
	std::vector<Span> out;
	for (const auto& t : data) {
		if (normalize_id(t.value("traceID", ""), 32) != trace_id ||
		    (t.contains("warnings") && !t.at("warnings").empty()) || !t.at("spans").is_array())
			throw PartialResponse();
		std::map<std::string, model::ResourceAttributes> processes;
		if (auto it = t.find("processes"); it != t.end() && it->is_object()) {
			for (const auto& [id, p] : it->items()) {
				auto& attrs = processes[id];
				if (!attrs.record("service.name", p.value("serviceName", "")))
					throw PartialResponse();
				if (p.contains("tags") && p["tags"].is_array()) {
					for (const auto& tag : p["tags"])
						if (tag.contains("value") && tag["value"].is_string() &&
						    !attrs.record(tag.value("key", ""),
						                  tag["value"].get<std::string>()))
							throw PartialResponse();
				}
			}
		}
		for (const auto& s : t.value("spans", nlohmann::json::array())) {
			if ((s.contains("traceID") && normalize_id(s.value("traceID", ""), 32) != trace_id) ||
			    (s.contains("warnings") && !s.at("warnings").empty()))
				throw PartialResponse();
			Span sp;
			sp.span_id = normalize_id(s.value("spanID", ""), 16);
			sp.name = s.value("operationName", "");
			int64_t start = s.value("startTime", int64_t{0});
			int64_t dur = s.value("duration", int64_t{0});
			if (start < 0 || dur < 0 || start > INT64_MAX / 1000 - dur)
				throw PartialResponse();
			sp.start = from_unix_micro(start);
			sp.end = from_unix_micro(start + dur);
			for (const auto& ref : s.value("references", nlohmann::json::array())) {
				if (ref.value("refType", "") == "CHILD_OF" &&
				    (!ref.contains("traceID") ||
				     normalize_id(ref.value("traceID", ""), 32) == trace_id)) {
					sp.parent_id = normalize_id(ref.value("spanID", ""), 16);
					break;
				}
			}
			for (const auto& tag : s.value("tags", nlohmann::json::array())) {
				sp.attrs[tag.value("key", "")] =
				        tag_value(tag.contains("value") ? tag["value"] : nlohmann::json());
			}
			if (auto it = processes.find(s.value("processID", "")); it != processes.end())
				it->second.attach(sp.service, sp.attrs);
			out.push_back(std::move(sp));
		}
	}
	return out;
}

}  // namespace

void Options::validate() const {
	if (timeout < 1ms || timeout > 5min || token.find_first_of("\r\n") != std::string::npos)
		throw Error("invalid Jaeger timeout or credentials");
	if (!parse_http_url(url) || url.find_first_of("\r\n?#") != std::string::npos) {
		throw Error("url must be an http(s) URL");
	}
}

void decode_fields(config::Fields& f, Options& o) {
	f("url", o.url)("timeout", o.timeout)("token", o.token);
}

Backend::Backend(Options o) : opts_(std::move(o)) {
	opts_.validate();
	base_ = parse_http_url(opts_.url).value();
}

std::vector<Span> Backend::trace(const std::string& trace_id) {
	httplib::Client cli(base_.origin());
	auto secs = std::chrono::duration_cast<std::chrono::microseconds>(opts_.timeout);
	cli.set_max_timeout(opts_.timeout);
	cli.set_connection_timeout(secs);
	cli.set_read_timeout(secs);
	cli.set_write_timeout(secs);
	httplib::Headers headers;
	if (!opts_.token.empty()) {
		headers.emplace("Authorization", "Bearer " + opts_.token);
	}
	std::string body;
	bool too_large = false;
	auto res =
	        cli.Get(base_.path + "/api/traces/" + path_escape(trace_id), headers, [&](const char* data, size_t n) {
		        if (body.size() + n > kMaxBody) {
			        too_large = true;
			        return false;
		        }
		        body.append(data, n);
		        return true;
	        });
	if (too_large) {
		throw Error("jaeger: response exceeds 64MiB");
	}
	if (!res) {
		throw Error(std::format("jaeger: {}", httplib::to_string(res.error())));
	}
	check_http_status(res->status);
	try {
		const auto root = nlohmann::json::parse(body);
		if ((root.contains("errors") && !root.at("errors").empty()) || !root.at("data").is_array())
			throw PartialResponse();
		const auto& data = root.at("data");
		if (data.empty())
			throw NotFound();
		auto spans = convert(data, trace_id);
		if (spans.empty())
			throw PartialResponse();
		return spans;
	} catch (const nlohmann::json::exception&) {
		throw PartialResponse();
	}
}

}  // namespace etrace::tracing::jaeger
