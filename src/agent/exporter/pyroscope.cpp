#include "agent/exporter/pyroscope.h"

#include <httplib.h>

#include <algorithm>
#include <format>
#include <map>
#include <nlohmann/json.hpp>

#include "platform/digest.h"
#include "query/service.h"
#include "storage/storage.h"

namespace etrace::agent::pyroscope {

namespace {

std::string sample_id(const model::Batch& batch, std::string_view key) {
	auto h = sha256_hex(std::format("{}:{}:{}:{}:{}", batch.id, batch.resource.agent_id,
	                                unix_nano(batch.window_start), unix_nano(batch.window_end), key))
	                 .substr(0, 32);
	h[12] = '8';
	h[16] = '8';
	return h.substr(0, 8) + "-" + h.substr(8, 4) + "-" + h.substr(12, 4) + "-" + h.substr(16, 4) + "-" +
	       h.substr(20);
}

}  // namespace

void Options::validate() const {
	if (!parse_http_url(url) || url.find_first_of("\r\n?#") != std::string::npos) {
		throw Error("pyroscope: expected absolute http(s) URL");
	}
	if (service_name.empty()) {
		throw Error("service_name is required");
	}
	if (tenant_id.find_first_of("\r\n") != std::string::npos || (username.empty() && !password.empty()))
		throw Error("invalid Pyroscope credentials");
	if (timeout < 1ms || timeout > 5min) {
		throw Error("timeout must be within 1ms and 5m");
	}
}

void decode_fields(config::Fields& f, Options& o) {
	f("url", o.url)("service_name", o.service_name)("tenant_id", o.tenant_id)("username", o.username)(
	        "password", o.password)("timeout", o.timeout);
}

Exporter::Exporter(Options o) : opts_(std::move(o)) {
	opts_.validate();
	base_ = parse_http_url(opts_.url).value();
}

std::vector<std::pair<std::string, std::string>> Exporter::labels(const model::Resource& r, const model::Task& t,
                                                                  bool gpu) const {
	std::vector<std::pair<std::string, std::string>> ls{{"__name__", gpu ? "gpu" : "offcpu"},
	                                                    {"service_name", opts_.service_name},
	                                                    {"node", r.node},
	                                                    {"etrace_provider", "etrace.offcpu"},
	                                                    {"etrace_conversion_version", "1"},
	                                                    {"etrace_evidence_kind", "observation"},
	                                                    {"comm", t.comm}};
	for (const auto& [k, v] : std::map<std::string, std::string>{
	             {"namespace", t.pod.ns}, {"pod", t.pod.name}, {"container", t.pod.container}}) {
		if (!v.empty()) {
			ls.emplace_back(k, v);
		}
	}
	for (const auto& [k, v] : r.labels) {
		if (!k.empty() && !k.starts_with("__") && !k.starts_with("etrace_") &&
		    std::ranges::none_of(ls, [&](const auto& label) { return label.first == k; }))
			ls.emplace_back(k, v);
	}
	std::stable_sort(ls.begin(), ls.end(), [](const auto& a, const auto& b) { return a.first < b.first; });
	return ls;
}

// build_body groups samples into one series per task identity and profile
// type: GPU waits are sent as gpu:gpu_wait:nanoseconds so they do not add
// to the off-CPU profile.
std::string Exporter::build_body(const model::Batch& b) const {
	std::map<std::string, std::vector<storage::ChainValue>> groups;
	std::map<std::string, model::Task> tasks;
	for (const auto& s : b.offcpu) {
		std::string key = std::string(s.reason == model::OffCPUReason::gpu ? "g" : "o") + '\0' + s.task.comm +
		                  '\0' + s.task.pod.ns + '\0' + s.task.pod.name + '\0' + s.task.pod.container;
		tasks[key] = s.task;
		groups[key].push_back(storage::ChainValue{s.task.comm, model::symbols(s.stack), storage::hops(s.chain),
		                                          s.blocked_ns, s.count});
	}
	if (groups.empty()) {
		return "";
	}
	nlohmann::ordered_json series = nlohmann::ordered_json::array();
	for (const auto& [key, vals] : groups) {
		bool gpu = key[0] == 'g';
		auto raw =
		        query::offcpu_profile(vals, b.window_start, b.window_end, gpu ? "gpu_wait" : "off_cpu").gzip();
		nlohmann::ordered_json ls = nlohmann::ordered_json::array();
		for (const auto& [n, v] : labels(b.resource, tasks[key], gpu)) {
			ls.push_back({{"name", n}, {"value", v}});
		}
		nlohmann::ordered_json sample;
		sample["ID"] = sample_id(b, key);
		sample["rawProfile"] = base64_encode(raw);
		nlohmann::ordered_json s;
		s["labels"] = std::move(ls);
		s["samples"] = nlohmann::ordered_json::array({std::move(sample)});
		series.push_back(std::move(s));
	}
	nlohmann::ordered_json body;
	body["series"] = std::move(series);
	return body.dump(-1, ' ', false, nlohmann::json::error_handler_t::replace);
}

void Exporter::export_batch(std::stop_token stop, const model::Batch& b) {
	std::string body;
	try {
		body = build_body(b);
	} catch (const std::exception& e) {
		throw PermanentError(e.what());
	}
	if (body.empty()) {
		return;
	}
	httplib::Client cli(base_.origin());
	auto t = std::chrono::duration_cast<std::chrono::microseconds>(opts_.timeout);
	cli.set_max_timeout(opts_.timeout);
	cli.set_payload_max_length(1 << 20);
	cli.set_connection_timeout(t);
	cli.set_read_timeout(t);
	cli.set_write_timeout(t);
	httplib::Headers headers;
	if (!opts_.tenant_id.empty()) {
		headers.emplace("X-Scope-OrgID", opts_.tenant_id);
	}
	if (!opts_.username.empty()) {
		cli.set_basic_auth(opts_.username, opts_.password);
	}
	std::stop_callback cancel(stop, [&cli] { cli.stop(); });
	if (stop.stop_requested())
		throw Error("Pyroscope export cancelled");
	auto res = cli.Post(base_.path + "/push.v1.PusherService/Push", headers, body, "application/json");
	if (!res) {
		throw Error(std::format("PROFILE_BACKEND_UNAVAILABLE: pyroscope {}", httplib::to_string(res.error())));
	}
	if (res->status == 200) {
		if (!res->body.empty()) {
			const auto ack = nlohmann::json::parse(res->body, nullptr, false);
			if (!ack.is_object() || ack.contains("error") || ack.contains("code"))
				throw PermanentError("pyroscope: invalid acknowledgement");
		}
		return;
	}
	const auto err = std::format("pyroscope HTTP status {}", res->status);
	if (res->status == 429 || res->status >= 500) {
		throw Error("PROFILE_BACKEND_UNAVAILABLE: " + err);
	}
	throw PermanentError(err);
}

}  // namespace etrace::agent::pyroscope
