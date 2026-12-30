#pragma once
#include <atomic>
#include <chrono>
#include <string>
#include <vector>
#include "collector/causality/admission.h"
#include "graph_worker/k8s_lease.h"

namespace etrace::collector {
FactQuota local_quota(FactQuota total, uint32_t slots);
std::string quota_scope(const FactQuota& tenant, const FactQuota& job);

class QuotaSlot {
	using Time = std::chrono::steady_clock::time_point;
	struct Observation {
		std::string stamp;
		Time seen;
	};

public:
	QuotaSlot(causality::LeaseHttpClient&, std::string_view ns, std::string_view tenant, uint32_t slots,
	          std::string scope);
	// Only the refresh loop mutates the ledger. Readers observe the local deadline.
	bool refresh(Time start);
	bool valid(Time now) const;

private:
	causality::LeaseHttpClient& client_;
	std::string path_, scope_, owner_;
	std::vector<Observation> observed_;
	std::atomic<Time> until_{};
};
}  // namespace etrace::collector
