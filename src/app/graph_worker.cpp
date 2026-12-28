#include "app/graph_worker.h"

#include <algorithm>
#include <cstdlib>
#include <map>
#include <memory>
#include <set>
#include <tuple>

#include "graph_worker/k8s_lease.h"
#include "graph_worker/worker.h"
#include "platform/hex.h"
#include "platform/lifecycle.h"
#include "platform/url.h"
#include "storage/drivers.h"

namespace etrace::causality {
void decode_fields(config::Fields& f, DeviceSource& d) {
	f("job", d.job)("host", d.host)("device", d.device)("generation", d.generation)("source", d.source)(
	        "epoch", d.epoch)("attestor", d.attestor)("physical_device", d.physical_device)(
	        "physical_generation", d.physical_generation)("sharing", d.sharing)("contexts", d.contexts)(
	        "heartbeat_ttl_ns", d.heartbeat_ttl_ns);
}

void decode_fields(config::Fields& f, Reference& r) {
	f("diagnosis_id", r.diagnosis_id)("revision", r.revision)("baseline_ns", r.baseline_ns)("model", r.model);
}
}  // namespace etrace::causality
namespace etrace::app::graph_worker {

void decode_fields(config::Fields& f, LeaseConfig& c) {
	f("k8s_enabled", c.k8s_enabled)("worker_id", c.worker_id)("ttl", c.ttl)("k8s_api_server", c.k8s_api_server)(
	        "k8s_namespace", c.k8s_namespace)("k8s_token_file", c.k8s_token_file)("k8s_ca_file", c.k8s_ca_file)(
	        "k8s_timeout", c.k8s_timeout);
}

void LeaseConfig::validate() const {
	if (ttl < 5s || ttl > 10min) {
		throw Error("lease ttl must be between 5s and 10m");
	}
	if (k8s_timeout < 100ms || k8s_timeout > 1min) {
		throw Error("k8s_timeout must be between 100ms and 1m");
	}
	if (!k8s_api_server.empty() && (!k8s_api_server.starts_with("https://") || !parse_http_url(k8s_api_server))) {
		throw Error("k8s_api_server must be an https URL");
	}
}

void decode_fields(config::Fields& f, Config& c) {
	decode_common(f, c.common);
	f("storage", c.storage)("tenant", c.tenant)("worker_pool", c.worker_pool)("poll_interval", c.poll_interval)(
	        "max_events", c.budget.max_events)("max_edges", c.budget.max_edges)(
	        "max_input_bytes", c.budget.max_input_bytes)("lease", c.lease)("task_timeout", c.task_timeout)(
	        "max_attempts", c.max_attempts)("batch_limit", c.batch_limit)("references", c.references)(
	        "device_sources", c.budget.device_sources)("trusted_memberships", c.budget.trusted_memberships)(
	        "max_result_bytes", c.budget.max_result_bytes);
}

void Config::validate() const {
	if (worker_pool.empty() || worker_pool.size() > 64 ||
	    worker_pool.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-") !=
	            std::string::npos)
		throw Error("invalid worker pool");
	if (tenant.empty() || tenant.size() > 128 || !storage::supports_causality(storage)) {
		throw Error("graph worker requires a tenant and enabled ClickHouse causality storage");
	}
	if (poll_interval < 100ms || poll_interval > 1min || budget.max_events == 0 || budget.max_events > 50000 ||
	    budget.max_edges == 0 || budget.max_edges > 100000 || budget.max_input_bytes == 0 ||
	    budget.max_input_bytes > 32 * 1024 * 1024) {
		throw Error("invalid graph worker budget");
	}
	if (task_timeout < 1s || task_timeout > 10min || !max_attempts || max_attempts > 20 || !batch_limit ||
	    batch_limit > 256 || references.size() > 256 || budget.max_result_bytes < 4096 ||
	    budget.max_result_bytes > 8 * 1024 * 1024)
		throw Error("invalid worker limits");
	std::set<std::pair<std::string, uint64_t>> ids;
	for (auto& ref : references)
		if (!is_lower_hex(ref.diagnosis_id, 64) || !ref.revision || !ref.baseline_ns || ref.model.empty() ||
		    ref.model.size() > 128 || !ids.emplace(ref.diagnosis_id, ref.revision).second)
			throw Error("invalid or duplicate worker reference");
	std::set<std::pair<std::string, std::string>> sources;
	std::map<std::tuple<std::string, std::string, std::string>, const causality::DeviceSource*> devices;
	if (budget.trusted_memberships.size() > 256 ||
	    std::ranges::any_of(budget.trusted_memberships,
	                        [](const auto& digest) { return !is_lower_hex(digest, 64); }))
		throw Error("invalid trusted membership digest");
	if (budget.device_sources.size() > 256)
		throw Error("too many device coverage sources");
	for (const auto& d : budget.device_sources) {
		for (const auto* field : {&d.job, &d.host, &d.device, &d.source, &d.attestor})
			if (field->empty() || field->size() > 256)
				throw Error("invalid device coverage binding");
		if (!d.epoch || !d.generation || d.source == d.attestor || d.physical_device.size() > 256 ||
		    d.physical_device.empty() != (d.physical_generation == 0) || d.device == d.physical_device ||
		    !sources.emplace(d.job, d.source).second || !sources.emplace(d.job, d.attestor).second ||
		    (!d.sharing.empty() && (d.contexts.empty() || (d.sharing != "mps" && d.sharing != "shared"))) ||
		    d.contexts.size() > 256 || std::ranges::find(d.contexts, 0u) != d.contexts.end() ||
		    std::set<uint32_t>(d.contexts.begin(), d.contexts.end()).size() != d.contexts.size())
			throw Error("invalid or duplicate device coverage source");
		auto [it, added] = devices.emplace(std::make_tuple(d.job, d.host, d.device), &d);
		const auto& prev = *it->second;
		if (!added &&
		    (d.sharing.empty() || prev.sharing != d.sharing || prev.generation != d.generation ||
		     prev.physical_generation != d.physical_generation || prev.physical_device != d.physical_device))
			throw Error("incompatible device coverage sources");
	}
	lease.validate();
}

void run(std::stop_token stop, const Config& c) {
	auto log = log::make(c.common.log, "etrace-graph-worker");
	auto storage = storage::open(c.storage);
	auto& repository = dynamic_cast<causality::Repository&>(*storage);

	std::string worker_id = c.lease.worker_id;
	if (worker_id.empty()) {
		const char* host = std::getenv("HOSTNAME");
		worker_id = (host && *host) ? std::string(host) : "etrace-graph-worker";
	}
	causality::WorkerOptions worker_opts{
	        .worker_id = worker_id,
	        .lease_ttl = c.lease.ttl,
	        .batch_limit = c.batch_limit,
	        .max_attempts = c.max_attempts,
	        .timeout = c.task_timeout,
	        .references = c.references,
	        .pool = c.worker_pool,
	};

	std::unique_ptr<causality::InClusterLeaseHttpClient> k8s_http;
	std::unique_ptr<causality::LeaseCoordinator> coordinator;
	if (c.lease.k8s_enabled) {
		k8s_http = std::make_unique<causality::InClusterLeaseHttpClient>(causality::K8sClientConfig{
		        .api_server = c.lease.k8s_api_server,
		        .ns = c.lease.k8s_namespace,
		        .token_file = c.lease.k8s_token_file,
		        .ca_cert_file = c.lease.k8s_ca_file,
		        .timeout = c.lease.k8s_timeout,
		});
		coordinator = std::make_unique<causality::K8sLeaseCoordinator>(*k8s_http, k8s_http->ns());
		log.info("graph worker HA lease enabled", {{"worker_id", worker_id}, {"namespace", k8s_http->ns()}});
	} else {
		coordinator = std::make_unique<causality::LocalLeaseCoordinator>();
	}

	telemetry::Registry registry;
	worker_opts.registry = &registry;
	telemetry::Admin admin(c.common.admin, registry, log);
	admin.add_readiness_check("storage", [&](Duration timeout) { storage->ping(timeout); });
	lifecycle::FuncComponent worker("graph-worker", [&](std::stop_token st) {
		causality::run_worker(st, repository, *coordinator, c.tenant, c.poll_interval, c.budget, worker_opts,
		                      log);
	});
	lifecycle::FuncComponent health("admin", [&](std::stop_token st) { admin.run(st); });
	lifecycle::run(stop, c.common.shutdown_timeout, {&health, &worker}, {[&] { storage->close(); }});
}

}  // namespace etrace::app::graph_worker
