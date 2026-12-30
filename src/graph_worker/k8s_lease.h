#pragma once

#include <string>

#include "graph_worker/lease.h"
#include "platform/time.h"

namespace etrace::causality {

struct HttpResponse {
	int status = 0;
	std::string body;
};

// Transport port for Kubernetes coordination.k8s.io/v1 Lease API calls.
class LeaseHttpClient {
public:
	virtual ~LeaseHttpClient() = default;
	virtual HttpResponse get(const std::string& path) = 0;
	virtual HttpResponse post(const std::string& path, const std::string& json_body) = 0;
	virtual HttpResponse put(const std::string& path, const std::string& json_body) = 0;
};

struct K8sClientConfig {
	std::string api_server;
	std::string ns;
	std::string token_file = "/var/run/secrets/kubernetes.io/serviceaccount/token";
	std::string ca_cert_file = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt";
	std::string namespace_file = "/var/run/secrets/kubernetes.io/serviceaccount/namespace";
	Duration timeout = 5s;
};

// Resolves in-cluster Kubernetes API server URL and namespace from standard
// ServiceAccount files and environment variables when not explicitly set.
K8sClientConfig resolve_in_cluster_config(K8sClientConfig cfg);

// HTTPS client backed by Kubernetes ServiceAccount bearer token and cluster CA.
class InClusterLeaseHttpClient final : public LeaseHttpClient {
public:
	explicit InClusterLeaseHttpClient(K8sClientConfig cfg);

	HttpResponse get(const std::string& path) override;
	HttpResponse post(const std::string& path, const std::string& json_body) override;
	HttpResponse put(const std::string& path, const std::string& json_body) override;

	const std::string& ns() const noexcept { return cfg_.ns; }

private:
	HttpResponse send(const char* method, const std::string& path, const std::string* body);

	K8sClientConfig cfg_;
};

// Kubernetes Lease-backed coordinator using resourceVersion CAS so multiple
// graph-worker replicas coordinate without abusing ClickHouse as a lock (SPEC §14).
class K8sLeaseCoordinator final : public LeaseCoordinator {
public:
	K8sLeaseCoordinator(LeaseHttpClient& http, std::string ns);

	std::optional<Lease> acquire(std::string_view partition_key, std::string_view holder_id, Duration ttl) override;
	bool renew(const Lease& lease, Duration ttl) override;
	bool valid(const Lease& lease) const override;
	void release(const Lease& lease) override;
	bool commit(const Lease& lease, const Publication& next) override;
	Publication lookup(std::string_view key) const override;

private:
	std::string lease_name(std::string_view partition_key) const;
	std::string lease_path(const std::string& name) const;
	std::string collection_path() const;

	LeaseHttpClient& http_;
	std::string ns_;
};

}  // namespace etrace::causality
