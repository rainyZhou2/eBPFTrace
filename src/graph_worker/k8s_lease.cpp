#include "graph_worker/k8s_lease.h"

#include <httplib.h>
#include <nlohmann/json.hpp>

#include <chrono>
#include <cstdlib>
#include <format>
#include <fstream>
#include <sstream>

#include "platform/digest.h"
#include "platform/error.h"
#include "platform/url.h"

namespace etrace::causality {
namespace {

using Json = nlohmann::json;

int64_t unix_seconds_now() {
	return std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now().time_since_epoch())
	        .count();
}

std::string read_trimmed_file(const std::string& path) {
	std::ifstream in(path);
	if (!in) {
		return {};
	}
	std::ostringstream ss;
	ss << in.rdbuf();
	std::string s = ss.str();
	while (!s.empty() && (s.back() == '\n' || s.back() == '\r' || s.back() == ' ' || s.back() == '\t')) {
		s.pop_back();
	}
	return s;
}

}  // namespace

K8sClientConfig resolve_in_cluster_config(K8sClientConfig cfg) {
	if (cfg.api_server.empty()) {
		const char* host = std::getenv("KUBERNETES_SERVICE_HOST");
		const char* port = std::getenv("KUBERNETES_SERVICE_PORT");
		if (host && *host) {
			const std::string host_str(host);
			const std::string port_str = (port && *port) ? std::string(port) : "443";
			if (host_str.find(':') != std::string::npos && host_str.front() != '[') {
				cfg.api_server = std::format("https://[{}]:{}", host_str, port_str);
			} else {
				cfg.api_server = std::format("https://{}:{}", host_str, port_str);
			}
		}
	}
	if (cfg.ns.empty()) {
		cfg.ns = read_trimmed_file(cfg.namespace_file);
	}
	if (cfg.ns.empty()) {
		cfg.ns = "default";
	}
	return cfg;
}

InClusterLeaseHttpClient::InClusterLeaseHttpClient(K8sClientConfig cfg)
    : cfg_(resolve_in_cluster_config(std::move(cfg))) {
	auto parsed = parse_http_url(cfg_.api_server);
	if (!parsed) {
		throw Error("invalid Kubernetes API server URL for K8sLeaseCoordinator");
	}
	cfg_.api_server = parsed->origin();
}

HttpResponse InClusterLeaseHttpClient::send(const char* method, const std::string& path, const std::string* body) {
	const std::string token = read_trimmed_file(cfg_.token_file);
	if (token.empty()) {
		throw Error(std::format("empty Kubernetes ServiceAccount token at {}", cfg_.token_file));
	}

	httplib::Client cli(cfg_.api_server);
	const auto us = std::chrono::duration_cast<std::chrono::microseconds>(cfg_.timeout);
	cli.set_connection_timeout(us);
	cli.set_read_timeout(us);
	cli.set_write_timeout(us);
	if (!cfg_.ca_cert_file.empty()) {
		cli.set_ca_cert_path(cfg_.ca_cert_file);
	}
	cli.enable_server_certificate_verification(true);
	cli.set_bearer_token_auth(token);

	httplib::Headers headers{{"Accept", "application/json"}};
	httplib::Result res;
	if (std::string_view(method) == "GET") {
		res = cli.Get(path, headers);
	} else if (std::string_view(method) == "POST") {
		res = cli.Post(path, headers, body ? *body : std::string{}, "application/json");
	} else if (std::string_view(method) == "PUT") {
		res = cli.Put(path, headers, body ? *body : std::string{}, "application/json");
	} else {
		return {0, ""};
	}

	if (!res) {
		return {0, httplib::to_string(res.error())};
	}
	return {res->status, res->body};
}

HttpResponse InClusterLeaseHttpClient::get(const std::string& path) { return send("GET", path, nullptr); }

HttpResponse InClusterLeaseHttpClient::post(const std::string& path, const std::string& json_body) {
	return send("POST", path, &json_body);
}

HttpResponse InClusterLeaseHttpClient::put(const std::string& path, const std::string& json_body) {
	return send("PUT", path, &json_body);
}

K8sLeaseCoordinator::K8sLeaseCoordinator(LeaseHttpClient& http, std::string ns)
    : http_(http), ns_(std::move(ns)) {}

std::string K8sLeaseCoordinator::lease_name(std::string_view partition_key) const {
	return "etrace-" + sha256_hex(std::string(partition_key)).substr(0, 24);
}

std::string K8sLeaseCoordinator::collection_path() const {
	return std::format("/apis/coordination.k8s.io/v1/namespaces/{}/leases", ns_);
}

std::string K8sLeaseCoordinator::lease_path(const std::string& name) const {
	return std::format("{}/{}", collection_path(), name);
}

std::optional<Lease> K8sLeaseCoordinator::acquire(std::string_view partition_key, std::string_view holder_id,
                                                  Duration ttl) {
	const auto name = lease_name(partition_key);
	const auto ttl_sec = std::max<int64_t>(1, std::chrono::duration_cast<std::chrono::seconds>(ttl).count());
	const int64_t now_sec = unix_seconds_now();

	auto get_res = http_.get(lease_path(name));
	if (get_res.status == 404) {
		Json body{
		        {"apiVersion", "coordination.k8s.io/v1"},
		        {"kind", "Lease"},
		        {"metadata", {{"name", name}, {"namespace", ns_}}},
		        {"spec",
		         {{"holderIdentity", std::string(holder_id)},
		          {"leaseDurationSeconds", ttl_sec},
		          {"leaseTransitions", 1},
		          {"renewTime", std::to_string(now_sec)}}},
		};
		auto post_res = http_.post(collection_path(), body.dump());
		if (post_res.status < 200 || post_res.status >= 300) {
			return std::nullopt;
		}
		auto created = Json::parse(post_res.body, nullptr, false);
		uint64_t token = 1;
		if (!created.is_discarded() && created.contains("spec") && created["spec"].contains("leaseTransitions")) {
			token = created["spec"]["leaseTransitions"].get<uint64_t>();
		}
		return Lease{
		        .partition_key = std::string(partition_key),
		        .holder_id = std::string(holder_id),
		        .fencing_token = token,
		        .expires_at = std::chrono::steady_clock::now() + ttl,
		};
	}

	if (get_res.status < 200 || get_res.status >= 300) {
		return std::nullopt;
	}
	auto current = Json::parse(get_res.body, nullptr, false);
	if (current.is_discarded() || !current.contains("metadata") || !current.contains("spec")) {
		return std::nullopt;
	}
	const std::string cur_holder = current["spec"].value("holderIdentity", "");
	const int64_t cur_renew = std::stoll(current["spec"].value("renewTime", "0"));
	const int64_t cur_dur = current["spec"].value("leaseDurationSeconds", ttl_sec);
	uint64_t transitions = current["spec"].value("leaseTransitions", uint64_t{0});

	const bool expired = (now_sec - cur_renew) >= cur_dur;
	if (!cur_holder.empty() && cur_holder != holder_id && !expired) {
		return std::nullopt;
	}
	if (cur_holder != holder_id) {
		transitions += 1;
	}

	current["spec"]["holderIdentity"] = std::string(holder_id);
	current["spec"]["leaseDurationSeconds"] = ttl_sec;
	current["spec"]["leaseTransitions"] = transitions;
	current["spec"]["renewTime"] = std::to_string(now_sec);

	auto put_res = http_.put(lease_path(name), current.dump());
	if (put_res.status < 200 || put_res.status >= 300) {
		return std::nullopt;
	}
	return Lease{
	        .partition_key = std::string(partition_key),
	        .holder_id = std::string(holder_id),
	        .fencing_token = transitions,
	        .expires_at = std::chrono::steady_clock::now() + ttl,
	};
}

bool K8sLeaseCoordinator::renew(const Lease& lease, Duration ttl) {
	auto res = acquire(lease.partition_key, lease.holder_id, ttl);
	return res.has_value() && res->fencing_token == lease.fencing_token;
}

bool K8sLeaseCoordinator::valid(const Lease& lease) const {
	if (std::chrono::steady_clock::now() >= lease.expires_at) {
		return false;
	}
	auto get_res = http_.get(lease_path(lease_name(lease.partition_key)));
	if (get_res.status < 200 || get_res.status >= 300) {
		return false;
	}
	auto current = Json::parse(get_res.body, nullptr, false);
	if (current.is_discarded() || !current.contains("spec")) {
		return false;
	}
	return current["spec"].value("holderIdentity", "") == lease.holder_id &&
	       current["spec"].value("leaseTransitions", uint64_t{0}) == lease.fencing_token;
}

void K8sLeaseCoordinator::release(const Lease& lease) {
	const auto name = lease_name(lease.partition_key);
	auto get_res = http_.get(lease_path(name));
	if (get_res.status < 200 || get_res.status >= 300) {
		return;
	}
	auto current = Json::parse(get_res.body, nullptr, false);
	if (current.is_discarded() || !current.contains("spec")) {
		return;
	}
	if (current["spec"].value("holderIdentity", "") == lease.holder_id &&
	    current["spec"].value("leaseTransitions", uint64_t{0}) == lease.fencing_token) {
		current["spec"]["holderIdentity"] = "";
		(void)http_.put(lease_path(name), current.dump());
	}
}

}  // namespace etrace::causality
