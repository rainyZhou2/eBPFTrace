#pragma once

#include <stop_token>
#include <string_view>

#include "causality/engine.h"
#include "graph_worker/lease.h"
#include "platform/log.h"
#include "platform/time.h"
#include "storage/causality.h"

namespace etrace::causality {

struct WorkerOptions {
	std::string worker_id = "worker-0";
	Duration lease_ttl = 30s;
	size_t batch_limit = 8;
};

void run_worker(std::stop_token stop, Repository& repository, LeaseCoordinator& coordinator, std::string_view tenant,
                Duration interval, const SolveBudget& budget, const WorkerOptions& opts, const log::Logger& log);

void run_worker(std::stop_token stop, Repository& repository, std::string_view tenant, Duration interval,
                const SolveBudget& budget, const log::Logger& log);

}  // namespace etrace::causality
