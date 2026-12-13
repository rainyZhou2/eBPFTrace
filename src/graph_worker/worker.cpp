#include "graph_worker/worker.h"

#include <format>

#include "platform/digest.h"
#include "platform/sync.h"

namespace etrace::causality {
namespace {

std::string partition_key(std::string_view tenant, const Job& job) {
	return std::format("{}:{}:{}:{}", tenant, job.request.job_id(), job.request.begin_ns(), job.request.end_ns());
}

struct ScopedLease {
	LeaseCoordinator& coordinator;
	Lease lease;
	bool active = true;

	~ScopedLease() {
		if (active) {
			coordinator.release(lease);
		}
	}
};

}  // namespace

void run_worker(std::stop_token stop, Repository& repository, LeaseCoordinator& coordinator, std::string_view tenant,
                Duration interval, const SolveBudget& budget, const WorkerOptions& opts, const log::Logger& log) {
	while (!stop.stop_requested()) {
		try {
			for (const auto& job : repository.pending(tenant, opts.batch_limit)) {
				if (stop.stop_requested()) {
					break;
				}
				const auto key = partition_key(tenant, job);
				auto acquired = coordinator.acquire(key, opts.worker_id, opts.lease_ttl);
				if (!acquired) {
					continue;
				}
				ScopedLease guard{coordinator, *acquired};
				try {
					auto input =
					        repository.load(tenant, job, budget.max_events, budget.max_input_bytes);
					input.clear_revision();
					auto fingerprint = sha256_hex(input.SerializeAsString());
					input.set_revision(job.revision);
					if (stop.stop_requested() || !coordinator.valid(guard.lease)) {
						continue;
					}
					auto diagnosis = fingerprint == job.previous_input_hash
					                         ? v1::Diagnosis{}
					                         : solve(input, budget);
					if (!stop.stop_requested() && coordinator.renew(guard.lease, opts.lease_ttl)) {
						repository.publish(tenant, job, diagnosis, fingerprint);
					}
				} catch (const std::exception& e) {
					log.warn("diagnosis processing failed", {{"diagnosis", job.id}, {"err", e}});
				}
			}
		} catch (const std::exception& e) {
			log.warn("diagnosis polling failed", {{"err", e}});
		}
		sleep_for(stop, interval);
	}
}

void run_worker(std::stop_token stop, Repository& repository, std::string_view tenant, Duration interval,
                const SolveBudget& budget, const log::Logger& log) {
	LocalLeaseCoordinator local;
	run_worker(stop, repository, local, tenant, interval, budget, WorkerOptions{}, log);
}

}  // namespace etrace::causality
