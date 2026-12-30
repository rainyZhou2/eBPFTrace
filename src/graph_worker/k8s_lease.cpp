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
#include "platform/json_record.h"
#include "platform/url.h"

namespace etrace::causality {
namespace {

using Json = nlohmann::json;

std::string micro_time() {
	const auto t = now();
	return std::format("{}.{:06}Z", format_rfc3339nano(t).substr(0, 19), (unix_nano(t) % 1000000000) / 1000);
}

enum class Lifetime { invalid, live, expired };

Lifetime lifetime(const Json& spec) {
	if (!spec.contains("renewTime") || !spec["renewTime"].is_string() || !spec.contains("leaseDurationSeconds") ||
	    !spec["leaseDurationSeconds"].is_number_unsigned())
		return Lifetime::invalid;
	const auto renewed = parse_rfc3339(spec["renewTime"].get_ref<const std::string&>());
	const auto seconds = spec["leaseDurationSeconds"].get<uint64_t>();
	if (!renewed || seconds == 0 || seconds > 600)
		return Lifetime::invalid;
	return *renewed > now() - std::chrono::seconds(seconds) ? Lifetime::live : Lifetime::expired;
}

constexpr auto kPublication = "etrace.io/publication";

Publication publication(const Json& resource) {
	const auto& meta = resource.at("metadata");
	if (!meta.contains("annotations") || !meta.at("annotations").contains(kPublication))
		return {};
	const auto record = parse_flat_record(meta.at("annotations").at(kPublication).get<std::string>());
	if (!record.is_object() || !record.contains("revision") || !record["revision"].is_number_unsigned() ||
	    !record.contains("cutoff") || !record["cutoff"].is_number_unsigned() || record["cutoff"] > INT64_MAX)
		throw Error("invalid publication metadata");
	Publication result{record.at("revision").get<uint64_t>(), record.at("cutoff").get<int64_t>(),
	                   record.at("digest").get<std::string>(), record.value("root", "")};
	if (!result.valid())
		throw Error("invalid publication metadata");
	return result;
}

using Clock = std::chrono::steady_clock;

bool versioned(const Json& resource) {
	if (!resource.is_object() || !resource.contains("spec") || !resource["spec"].is_object() ||
	    !resource.contains("metadata") || !resource["metadata"].is_object())
		return false;
	const auto& meta = resource["metadata"];
	for (const auto* field : {"uid", "resourceVersion"})
		if (!meta.contains(field) || !meta[field].is_string() ||
		    meta[field].get_ref<const std::string&>().empty())
			return false;
	return !meta.contains("deletionTimestamp") || meta["deletionTimestamp"].is_null();
}

bool owns(const Json& resource, const Lease& lease) {
	if (Clock::now() >= lease.expires_at || !versioned(resource) ||
	    resource["metadata"]["uid"] != lease.resource_uid)
		return false;
	const auto& spec = resource["spec"];
	return spec.contains("holderIdentity") && spec["holderIdentity"] == lease.holder_id &&
	       spec.contains("leaseTransitions") && spec["leaseTransitions"].is_number_unsigned() &&
	       spec["leaseTransitions"] == lease.fencing_token && lifetime(spec) == Lifetime::live;
}

Json response_object(const HttpResponse& res) {
	if (res.status != 200 && res.status != 201)
		return {};
	return Json::parse(res.body, nullptr, false);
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
	if (partition_key.empty() || holder_id.empty() || ttl <= 0s || ttl > 10min)
		return std::nullopt;
	const auto name = lease_name(partition_key);
	const auto path = lease_path(name);
	const auto response = http_.get(path);
	const bool create = response.status == 404;
	Lease lease{.partition_key = std::string(partition_key), .holder_id = std::string(holder_id)};
	Json resource;
	if (create) {
		resource = {{"apiVersion", "coordination.k8s.io/v1"},
		            {"kind", "Lease"},
		            {"metadata", {{"name", name}, {"namespace", ns_}}}};
	} else {
		resource = response_object(response);
		if (!versioned(resource))
			return std::nullopt;
		const auto& spec = resource["spec"];
		if (!spec.value("holderIdentity", "").empty() && lifetime(spec) != Lifetime::expired)
			return std::nullopt;
		if (spec.contains("leaseTransitions") && !spec["leaseTransitions"].is_number_unsigned())
			return std::nullopt;
		lease.fencing_token = spec.value("leaseTransitions", uint64_t{});
		if (lease.fencing_token >= INT32_MAX)
			return std::nullopt;
		lease.resource_uid = resource["metadata"]["uid"].get<std::string>();
		lease.committed = publication(resource);
	}
	auto& spec = resource["spec"];
	spec["holderIdentity"] = lease.holder_id;
	spec["leaseDurationSeconds"] = std::chrono::ceil<std::chrono::seconds>(ttl).count();
	spec["leaseTransitions"] = ++lease.fencing_token;
	lease.expires_at = Clock::now() + ttl;
	spec["renewTime"] = micro_time();
	const auto granted = response_object(create ? http_.post(collection_path(), resource.dump())
	                                            : http_.put(path, resource.dump()));
	if (create && versioned(granted))
		lease.resource_uid = granted["metadata"]["uid"].get<std::string>();
	if (!owns(granted, lease) || publication(granted) != lease.committed)
		return std::nullopt;
	return lease;
}

bool K8sLeaseCoordinator::renew(const Lease& lease, Duration ttl) {
	if (Clock::now() >= lease.expires_at || ttl <= 0s || ttl > 10min)
		return false;
	const auto path = lease_path(lease_name(lease.partition_key));
	auto current = response_object(http_.get(path));
	if (!owns(current, lease))
		return false;
	current["spec"]["renewTime"] = micro_time();
	current["spec"]["leaseDurationSeconds"] = std::chrono::ceil<std::chrono::seconds>(ttl).count();
	return owns(response_object(http_.put(path, current.dump())), lease);
}

bool K8sLeaseCoordinator::valid(const Lease& lease) const {
	return Clock::now() < lease.expires_at &&
	       owns(response_object(http_.get(lease_path(lease_name(lease.partition_key)))), lease);
}

Publication K8sLeaseCoordinator::lookup(std::string_view key) const {
	const auto response = http_.get(lease_path(lease_name(key)));
	if (response.status == 404)
		return {};
	const auto resource = response_object(response);
	if (!versioned(resource))
		throw Error("missing lease version");
	return publication(resource);
}
bool K8sLeaseCoordinator::commit(const Lease& lease, const Publication& next) {
	if (!next.valid() || Clock::now() >= lease.expires_at)
		return false;
	const auto path = lease_path(lease_name(lease.partition_key));
	auto resource = response_object(http_.get(path));
	if (!owns(resource, lease))
		return false;
	const auto previous = publication(resource);
	if (previous == next)
		return true;
	if (!next.can_follow(previous))
		return false;
	resource["metadata"]["annotations"][kPublication] = Json{
	        {"revision", next.revision},
	        {"cutoff", next.cutoff},
	        {"digest", next.digest},
	        {"root", next.root},
	        {"token", lease.fencing_token}}.dump();
	auto confirmed = response_object(http_.put(path, resource.dump()));
	if (!versioned(confirmed) && Clock::now() < lease.expires_at)
		confirmed = response_object(http_.get(path));
	return owns(confirmed, lease) && publication(confirmed) == next;
}

void K8sLeaseCoordinator::release(const Lease& lease) {
	if (Clock::now() >= lease.expires_at)
		return;
	const auto path = lease_path(lease_name(lease.partition_key));
	const auto response = http_.get(path);
	if (response.status == 404)
		return;
	if (response.status != 200)
		throw Error("Kubernetes lease release read failed");
	auto current = response_object(response);
	if (!owns(current, lease))
		return;
	current["spec"]["holderIdentity"] = "";
	const auto released = http_.put(path, current.dump());
	if (released.status != 200 && released.status != 409)
		throw Error("Kubernetes lease release failed");
}

}  // namespace etrace::causality
