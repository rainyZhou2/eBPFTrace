#pragma once

#include <stop_token>
#include <string_view>

#include "causality/engine.h"
#include "graph_worker/adaptive_poll.h"
#include "graph_worker/lease.h"
#include "graph_worker/request_trace.h"
#include "graph_worker/scheduling.h"
#include "platform/log.h"
#include "platform/telemetry.h"
#include "platform/time.h"
#include "storage/causality.h"

namespace etrace::causality {

class InflightWindowCoalescer;
class ShadowInbox;
class WakeHintChannel;
struct Reference {
	std::string diagnosis_id;
	uint64_t revision = 0;
	uint64_t baseline_ns = 0;
	std::string model;
};
struct PartitionOptions {
	size_t shards = 0;
	size_t min_events = 35000;
	std::string cluster_uid;
	uint64_t routing_epoch = 0;
	bool publish = false;
	bool large_windows = false;
	bool device_pages = false;
};
struct WorkerOptions {
	std::string worker_id = "worker-0";
	Duration lease_ttl = 30s;
	size_t batch_limit = 8;
	size_t task_concurrency = 1;
	uint32_t max_attempts = 5;
	Duration timeout = 60s;
	telemetry::Registry* registry = nullptr;
	std::vector<Reference> references;
	std::string pool = "default";
	ShadowInbox* shadow = nullptr;
	std::string device_inventory_dir;
	bool stage_results = false;
	PartitionOptions partition;
	CostScheduling cost_scheduling;
	AdaptivePollConfig adaptive_poll;
	BoundedSlowWindowRing* slow_window_ring = nullptr;
	InflightWindowCoalescer* read_coalescer = nullptr;
	WakeHintChannel* wake_hints = nullptr;
	bool slot_refill = false;
};

void run_worker(std::stop_token stop, Repository& repository, LeaseCoordinator& coordinator, std::string_view tenant,
                Duration interval, const SolveBudget& budget, const WorkerOptions& opts, const log::Logger& log);

void run_worker(std::stop_token stop, Repository& repository, std::string_view tenant, Duration interval,
                const SolveBudget& budget, const log::Logger& log);

}  // namespace etrace::causality
