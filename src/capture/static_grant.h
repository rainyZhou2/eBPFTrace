#pragma once

#include <chrono>
#include <cstdint>
#include <string>
#include <vector>

#include "agent/policy/session_budget.h"
#include "platform/time.h"

namespace etrace::capture {

struct LocalConfig;

struct StaticGrantPolicy {
	bool enabled = false;
	std::string file, authority, site, cluster_uid, rack, job_attempt, binding_id;
	std::vector<std::string> domains;
	int64_t topology_version = 0, binding_generation = 0;
	std::string lease_uid;
	void validate() const;
};

void decode_fields(config::Fields&, StaticGrantPolicy&);

struct PermitWindow {
	std::chrono::steady_clock::time_point deadline;
	int64_t issued_ns, expires_ns;
	uint64_t fence;
	std::string grant_id;
};

class StaticGrantGate {
public:
	StaticGrantGate(const LocalConfig&, std::string boot_id, std::string process_birth);
	[[nodiscard]] PermitWindow consume(Duration requested, uint64_t previous_fence, int64_t trigger_deadline_ns,
	                                   Time now, std::chrono::steady_clock::time_point monotonic) const;
	[[nodiscard]] bool installed(const std::string& grant_id, Time wall) const;

private:
	const LocalConfig& config_;
	std::string boot_id_, process_birth_;
};

}  // namespace etrace::capture
