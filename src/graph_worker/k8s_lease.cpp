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

std::string micro_time() {
	const auto t = now();
	return std::format("{}.{:06}Z", format_rfc3339nano(t).substr(0, 19), (unix_nano(t) % 1000000000) / 1000);
}

bool live(const Json& spec) {
	auto renewed = parse_rfc3339(spec.value("renewTime", ""));
	auto seconds = spec.value("leaseDurationSeconds", int64_t{});
	return renewed && seconds > 0 && seconds <= 600 && *renewed > now() - std::chrono::seconds(seconds);
}

constexpr auto kPublication = "etrace.io/publication";

Publication publication(const Json& resource) {
	const auto& meta = resource.at("metadata");
	if (!meta.contains("annotations") || !meta.at("annotations").contains(kPublication))
		return {};
	const auto record = Json::parse(meta.at("annotations").at(kPublication).get<std::string>());
	Publication result{record.at("revision").get<uint64_t>(), record.at("cutoff").get<int64_t>(),
	                   record.at("digest").get<std::string>()};
	if (!result.revision || result.cutoff <= 0 || result.digest.size() != 64)
		throw Error("invalid publication metadata");
	return result;
}

bool owns(const Json& spec, const Lease& lease) {
	return spec.value("holderIdentity", "") == lease.holder_id &&
	       spec.value("leaseTransitions", uint64_t{}) == lease.fencing_token && live(spec);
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
	if (!parsed || !cfg_.api_server.starts_with("https://")) {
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

HttpResponse InClusterLeaseHttpClient::get(const std::string& path) {
	return send("GET", path, nullptr);
}

HttpResponse InClusterLeaseHttpClient::post(const std::string& path, const std::string& json_body) {
	return send("POST", path, &json_body);
}

HttpResponse InClusterLeaseHttpClient::put(const std::string& path, const std::string& json_body) {
	return send("PUT", path, &json_body);
}

K8sLeaseCoordinator::K8sLeaseCoordinator(LeaseHttpClient& http, std::string ns) : http_(http), ns_(std::move(ns)) {}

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
	if (holder_id.empty() || ttl <= 0s || ttl > 10min)
		return std::nullopt;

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
		          {"renewTime", micro_time()}}},
		};
		auto post_res = http_.post(collection_path(), body.dump());
		if (post_res.status < 200 || post_res.status >= 300) {
			return std::nullopt;
		}
		auto created = Json::parse(post_res.body, nullptr, false);
		uint64_t token = 1;
		if (!created.is_discarded() && created.contains("spec") &&
		    created["spec"].contains("leaseTransitions")) {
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

	uint64_t transitions = current["spec"].value("leaseTransitions", uint64_t{0});

	const bool expired = !live(current["spec"]);
	if (!cur_holder.empty() && !parse_rfc3339(current["spec"].value("renewTime", "")))
		return std::nullopt;
	if (!cur_holder.empty() && !expired) {
		return std::nullopt;
	}
	if (cur_holder != holder_id || expired) {
		transitions += 1;
	}

	current["spec"]["holderIdentity"] = std::string(holder_id);
	current["spec"]["leaseDurationSeconds"] = ttl_sec;
	current["spec"]["leaseTransitions"] = transitions;
	current["spec"]["renewTime"] = micro_time();

	auto put_res = http_.put(lease_path(name), current.dump());
	if (put_res.status < 200 || put_res.status >= 300) {
		return std::nullopt;
	}
	return Lease{
	        .partition_key = std::string(partition_key),
	        .holder_id = std::string(holder_id),
	        .fencing_token = transitions,
	        .expires_at = std::chrono::steady_clock::now() + ttl,
	        .committed = publication(current),
	};
}

bool K8sLeaseCoordinator::renew(const Lease& lease, Duration ttl) {
	if (std::chrono::steady_clock::now() >= lease.expires_at || ttl <= 0s || ttl > 10min)
		return false;
	const auto path = lease_path(lease_name(lease.partition_key));
	const auto result = http_.get(path);
	if (result.status != 200)
		return false;
	auto current = Json::parse(result.body, nullptr, false);
	if (!current.contains("spec") || !owns(current["spec"], lease))
		return false;
	current["spec"]["renewTime"] = micro_time();
	current["spec"]["leaseDurationSeconds"] = std::chrono::ceil<std::chrono::seconds>(ttl).count();
	return http_.put(path, current.dump()).status == 200;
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
	return owns(current["spec"], lease);
}

bool K8sLeaseCoordinator::commit(const Lease& lease, const Publication& next) {
	if (!next.revision || next.cutoff <= 0 || next.digest.size() != 64 ||
	    std::chrono::steady_clock::now() >= lease.expires_at)
		return false;
	auto path = lease_path(lease_name(lease.partition_key));
	auto res = http_.get(path);
	if (res.status != 200)
		return false;
	auto resource = Json::parse(res.body, nullptr, false);
	if (!resource.contains("spec") || !resource.contains("metadata") ||
	    !resource["metadata"].contains("resourceVersion") || !owns(resource["spec"], lease))
		return false;
	const auto previous = publication(resource);
	if (previous.revision == next.revision)
		return previous.cutoff == next.cutoff && previous.digest == next.digest;
	if (previous.revision && (previous.revision + 1 != next.revision || previous.cutoff > next.cutoff))
		return false;
	// This resourceVersion CAS freezes one input and result before any ClickHouse visibility.
	resource["metadata"]["annotations"][kPublication] = Json{
	        {"revision", next.revision},
	        {"cutoff", next.cutoff},
	        {"digest", next.digest},
	        {"token", lease.fencing_token}}.dump();
	return http_.put(path, resource.dump()).status == 200;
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
		auto released = http_.put(lease_path(name), current.dump());
		if (released.status != 200 && released.status != 409)
			throw Error("Kubernetes lease release failed");
	}
}

}  // namespace etrace::causality
