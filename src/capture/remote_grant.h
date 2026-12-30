#pragma once

#include <memory>

#include "agent/policy/activation_permit.h"
#include "capture/static_grant.h"

namespace etrace::capture {

struct PlanBinding {
	std::string id, attempt;
	uint64_t generation = 0, process_birth = 0;
};

struct PlanPermits {
	bool enabled = false;
	std::string directory, tenant, authority, site, cluster_uid, rack, clock_file;
	std::vector<std::string> domains;
	int64_t topology_version = 0;
	PlanBinding resident;

	void validate(bool resident_adaptive) const;
	StaticGrantPolicy policy(const PlanBinding&) const;
};

void decode_fields(config::Fields&, PlanPermits&);

struct PermitIssuer {
	PlanPermits permits;
	std::string host, proc_root, ledger;
	uint64_t writes = 0;
	[[nodiscard]] std::unique_ptr<agent::policy::ActivationPermit> bind(const agent::FactOptions&,
	                                                                    const PlanBinding&) const;
};
}  // namespace etrace::capture
