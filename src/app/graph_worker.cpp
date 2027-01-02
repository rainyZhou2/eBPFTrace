#include "app/graph_worker.h"

#include <algorithm>
#include <cstdlib>
#include <memory>
#include <set>

#include "causality/partition/collective_reduction.h"
#include "causality/solver_policy.h"
#include "graph_worker/batch.h"
#include "graph_worker/k8s_lease.h"
#include "graph_worker/read_coalescer.h"
#include "graph_worker/request_trace.h"
#include "graph_worker/shadow.h"
#include "graph_worker/worker.h"
#include "platform/hex.h"
#include "platform/lifecycle.h"
#include "platform/url.h"
#include "storage/drivers.h"

namespace etrace::causality {
void decode_fields(config::Fields& f, JobWeight& entry) {
	f("job", entry.job)("weight", entry.weight);
}

void decode_fields(config::Fields& f, CostScheduling& c) {
	f("enabled", c.enabled)("capacity", c.capacity)("read_bytes_per_unit", c.read_bytes_per_unit)(
	        "cpu_us_per_unit", c.cpu_us_per_unit)("aging_credit_per_second", c.aging_credit_per_second)(
	        "prioritize_first_revision", c.prioritize_first_revision)("weights", c.weights);
}

void decode_fields(config::Fields& f, AdaptivePollConfig& c) {
	f("enabled", c.enabled)("active_interval", c.active_interval)("idle_cap", c.idle_cap)(
	        "max_immediate_polls", c.max_immediate_polls)("jitter_ppm", c.jitter_ppm)("seed", c.seed);
}

void decode_fields(config::Fields& f, DeviceSource& d) {
	f("job", d.job)("host", d.host)("device", d.device)("generation", d.generation)("source", d.source)(
	        "epoch", d.epoch)("attestor", d.attestor)("physical_device", d.physical_device)(
	        "physical_generation", d.physical_generation)("sharing", d.sharing)("contexts", d.contexts)(
	        "heartbeat_ttl_ns", d.heartbeat_ttl_ns)("owner_begin_ns", d.owner_begin_ns)("owner_end_ns",
	                                                                                    d.owner_end_ns);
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
	f("storage", c.storage)("tenant", c.tenant)("worker_pool", c.worker_pool)(
	        "device_inventory_dir", c.device_inventory_dir)("shadow_inbox", c.shadow_inbox)(
	        "stage_results", c.stage_results)("partition_shards", c.partition.shards)(
	        "partition_min_events", c.partition.min_events)("partition_cluster_uid", c.partition.cluster_uid)(
	        "partition_routing_epoch", c.partition.routing_epoch)("partition_publish", c.partition.publish)(
	        "partition_large_windows", c.partition.large_windows)(
	        "partition_device_pages", c.partition.device_pages)("poll_interval", c.poll_interval)(
	        "max_events", c.budget.max_events)("max_edges", c.budget.max_edges)(
	        "max_input_bytes", c.budget.max_input_bytes)("lease", c.lease)("task_timeout", c.task_timeout)(
	        "max_attempts", c.max_attempts)("batch_limit", c.batch_limit)("task_concurrency", c.task_concurrency)(
	        "slot_refill", c.slot_refill)("read_coalesce_enabled", c.read_coalesce_enabled)(
	        "read_coalesce_max_bytes", c.read_coalesce_max_bytes)(
	        "read_coalesce_max_inflight", c.read_coalesce_max_inflight)("slow_window_ring_capacity",
	                                                                    c.slow_window_ring_capacity)(
	        "slow_window_threshold_ns", c.slow_window_threshold_ns)("adaptive_poll", c.adaptive_poll)(
	        "cost_scheduling", c.cost_scheduling)("references", c.references)(
	        "device_sources", c.budget.device_sources)("trusted_memberships", c.budget.trusted_memberships)(
	        "max_result_bytes", c.budget.max_result_bytes);
}

void Config::validate() const {
	cost_scheduling.validate();
	if (cost_scheduling.enabled && batch_limit > cost_scheduling.capacity)
		throw Error("worker batch_limit exceeds cost scheduling capacity");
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
	    batch_limit > 256 || !task_concurrency || task_concurrency > causality::WorkerBatch::max_concurrency ||
	    references.size() > 256 || budget.max_result_bytes < 4096 || budget.max_result_bytes > 8 * 1024 * 1024)
		throw Error("invalid worker limits");
	if (read_coalesce_max_bytes > causality::InflightWindowCoalescer::kHardMaxCacheBytes ||
	    (read_coalesce_enabled && !read_coalesce_max_bytes) || !read_coalesce_max_inflight ||
	    read_coalesce_max_inflight > causality::InflightWindowCoalescer::kMaxInflight)
		throw Error("invalid worker read coalescer limits");
	if (slow_window_ring_capacity > 4096)
		throw Error("invalid slow window ring capacity");
	if (adaptive_poll.enabled &&
	    (adaptive_poll.active_interval < 50ms || adaptive_poll.idle_cap < adaptive_poll.active_interval ||
	     adaptive_poll.idle_cap > 1min || adaptive_poll.max_immediate_polls > 16 ||
	     adaptive_poll.jitter_ppm > 500000))
		throw Error("invalid adaptive poll configuration");
	std::set<std::pair<std::string, uint64_t>> ids;
	for (auto& ref : references)
		if (!is_lower_hex(ref.diagnosis_id, 64) || !ref.revision || !ref.baseline_ns || ref.model.empty() ||
		    ref.model.size() > 128 || !ids.emplace(ref.diagnosis_id, ref.revision).second)
			throw Error("invalid or duplicate worker reference");
	if (budget.trusted_memberships.size() > 256 ||
	    std::ranges::any_of(budget.trusted_memberships,
	                        [](const auto& digest) { return !is_lower_hex(digest, 64); }))
		throw Error("invalid trusted membership digest");
	if (partition.device_pages && budget.device_sources.size() > causality::kDeviceSourceLimit) {
		if (causality::partition::partition_inventory(budget.device_sources, budget).status !=
		    causality::partition::Status::ok)
			throw Error("invalid paged device inventory");
	} else if (auto error = causality::device_source_error(budget.device_sources); !error.empty())
		throw Error(std::string(error));
	if (partition.large_windows && !partition.publish)
		throw Error("large windows require partition publication");
	if (partition.shards || partition.publish) {
		if (!stage_results || !lease.k8s_enabled || partition.shards < 2 || partition.shards > 16 ||
		    !partition.min_events || partition.min_events > budget.max_events || !partition.routing_epoch ||
		    partition.cluster_uid.empty() || partition.cluster_uid.size() > 128 ||
		    partition.cluster_uid.find_first_not_of(
		            "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-") != std::string::npos)
			throw Error(
			        "partition execution requires staged results, Kubernetes leases, bounded shards and a "
			        "cluster route");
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
	        .task_concurrency = c.task_concurrency,
	        .max_attempts = c.max_attempts,
	        .timeout = c.task_timeout,
	        .references = c.references,
	        .pool = c.worker_pool,
	        .stage_results = c.stage_results,
	        .partition = c.partition,
	        .cost_scheduling = c.cost_scheduling,
	        .adaptive_poll = c.adaptive_poll,
	        .slot_refill = c.slot_refill,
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
	worker_opts.device_inventory_dir = c.device_inventory_dir;
	std::unique_ptr<causality::ShadowInbox> shadow;
	if (!c.shadow_inbox.empty()) {
		shadow = std::make_unique<causality::ShadowInbox>(c.shadow_inbox, registry);
		worker_opts.shadow = shadow.get();
	}
	std::unique_ptr<causality::InflightWindowCoalescer> coalescer;
	if (c.read_coalesce_enabled) {
		coalescer = std::make_unique<causality::InflightWindowCoalescer>(c.read_coalesce_max_bytes,
		                                                                 c.read_coalesce_max_inflight);
		worker_opts.read_coalescer = coalescer.get();
	}
	std::unique_ptr<causality::BoundedSlowWindowRing> slow_ring;
	if (c.slow_window_ring_capacity > 0) {
		slow_ring = std::make_unique<causality::BoundedSlowWindowRing>(c.slow_window_ring_capacity,
		                                                               c.slow_window_threshold_ns);
		worker_opts.slow_window_ring = slow_ring.get();
	}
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
