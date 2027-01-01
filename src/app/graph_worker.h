#pragma once

#include <stop_token>
#include <string>

#include "app/common.h"
#include "causality/engine.h"
#include "graph_worker/worker.h"
#include "platform/config.h"

namespace etrace::app::graph_worker {

struct LeaseConfig {
	bool k8s_enabled = false;
	std::string worker_id;
	Duration ttl = 30s;
	std::string k8s_api_server;
	std::string k8s_namespace;
	std::string k8s_token_file = "/var/run/secrets/kubernetes.io/serviceaccount/token";
	std::string k8s_ca_file = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt";
	Duration k8s_timeout = 5s;

	void validate() const;
};

void decode_fields(config::Fields& f, LeaseConfig& c);

struct Config {
	Common common;
	config::Plugin storage;
	std::string tenant;
	std::string worker_pool = "default";
	std::string shadow_inbox;
	bool stage_results = false;
	causality::PartitionOptions partition;
	std::string device_inventory_dir;
	Duration poll_interval = 2s;
	causality::SolveBudget budget;
	LeaseConfig lease;
	uint32_t max_attempts = 5;
	Duration task_timeout = 60s;
	size_t batch_limit = 8;
	size_t task_concurrency = 1;
	bool slot_refill = false;
	bool read_coalesce_enabled = false;
	size_t read_coalesce_max_bytes = 64ULL << 20;
	size_t read_coalesce_max_inflight = 64;
	size_t slow_window_ring_capacity = 0;
	uint64_t slow_window_threshold_ns = 1'400'000'000ULL;
	causality::AdaptivePollConfig adaptive_poll;
	std::vector<causality::Reference> references;
	causality::CostScheduling cost_scheduling;

	Config() { common.admin.listen = ":9434"; }
	void validate() const;
};

void decode_fields(config::Fields& f, Config& c);
void run(std::stop_token stop, const Config& c);

}  // namespace etrace::app::graph_worker
