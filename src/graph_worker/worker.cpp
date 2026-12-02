#include "graph_worker/worker.h"

#include "platform/digest.h"
#include "platform/sync.h"

namespace etrace::causality {

void run_worker(std::stop_token stop, Repository& repository, std::string_view tenant, Duration interval,
                const SolveBudget& budget, const log::Logger& log) {
	while (!stop.stop_requested()) {
		try {
			for (const auto& job : repository.pending(tenant, 8)) {
				if (stop.stop_requested()) {
					break;
				}
				try {
					auto input =
					        repository.load(tenant, job, budget.max_events, budget.max_input_bytes);
					input.clear_revision();
					auto fingerprint = sha256_hex(input.SerializeAsString());
					input.set_revision(job.revision);
					if (!stop.stop_requested()) {
						auto diagnosis = fingerprint == job.previous_input_hash
						                         ? v1::Diagnosis{}
						                         : solve(input, budget);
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

}  // namespace etrace::causality
