#include "capture/remote_grant.h"

#include <filesystem>
#include <fstream>
#include <utility>

#include "agent/fact_options.h"
#include "agent/source/process_scope.h"
#include "platform/error.h"

namespace etrace::capture {
namespace {
namespace fs = std::filesystem;

std::string boot_id(const std::string& proc) {
	std::string id;
	if (!(std::ifstream(proc + "/sys/kernel/random/boot_id") >> id))
		throw Error("cannot determine plan permit host boot id");
	return id;
}

class RemotePermit final : public agent::policy::ActivationPermit {
public:
	RemotePermit(const PermitIssuer& issuer, agent::FactOptions facts, const PlanBinding& binding)
	    : policy_(issuer.permits.policy(binding)),
	      facts_(std::move(facts)),
	      proc_(issuer.proc_root + "/" + std::to_string(facts_.target_pid)),
	      birth_(agent::birth_ns(proc_)),
	      gate_({policy_,
	             facts_,
	             issuer.host,
	             issuer.permits.tenant,
	             issuer.ledger,
	             {agent::policy::reservation(facts_), issuer.writes}},
	            boot_id(issuer.proc_root), std::to_string(birth_)) {
		if (!birth_ || (binding.process_birth && binding.process_birth != birth_) || !issuer.writes ||
		    issuer.ledger.empty())
			throw Error("invalid process or host reservation for plan permits");
		if (!issuer.permits.clock_file.empty()) {
			facts_.clock_mode = "file";
			facts_.clock_file = issuer.permits.clock_file;
		} else if (facts_.clock_mode == "configured")
			facts_.clock_mode = "kernel";
	}
	RemotePermit(const RemotePermit&) = delete;
	RemotePermit& operator=(const RemotePermit&) = delete;

	Clock::time_point acquire(Duration requested) override {
		if (agent::birth_ns(proc_) != birth_)
			throw Error("plan permit process generation changed");
		const auto start = Clock::now();
		window_ = gate_.consume(requested, 0, INT64_MAX, now(), start);
		return window_.deadline;
	}

	bool current() const override {
		return Clock::now() < window_.deadline && agent::birth_ns(proc_) == birth_ &&
		       gate_.installed(window_.grant_id, now()) && Clock::now() < window_.deadline;
	}

private:
	StaticGrantPolicy policy_;
	agent::FactOptions facts_;
	std::string proc_;
	uint64_t birth_;
	StaticGrantGate gate_;
	PermitWindow window_{};
};

bool absolute(const std::string& raw) {
	const fs::path path(raw);
	return path.is_absolute() && path.lexically_normal() == path && raw.find('\0') == std::string::npos;
}
}  // namespace

void decode_fields(config::Fields& f, PlanPermits& p) {
	p.enabled = true;
	f("directory", p.directory)("tenant", p.tenant)("authority", p.authority)("site", p.site)(
	        "cluster_uid", p.cluster_uid)("rack", p.rack)("domains", p.domains)(
	        "topology_version", p.topology_version)("clock_file", p.clock_file);
	f("resident_binding", p.resident.id)("resident_generation", p.resident.generation)("resident_attempt",
	                                                                                   p.resident.attempt);
}

StaticGrantPolicy PlanPermits::policy(const PlanBinding& binding) const {
	if (binding.generation >= INT64_MAX)
		throw Error("invalid plan permit generation");
	StaticGrantPolicy result{true,
	                         (fs::path(directory) / (binding.id + ".json")).string(),
	                         authority,
	                         site,
	                         cluster_uid,
	                         rack,
	                         binding.attempt,
	                         binding.id,
	                         domains,
	                         topology_version,
	                         static_cast<int64_t>(binding.generation),
	                         {}};
	result.validate();
	return result;
}

void PlanPermits::validate(bool resident_adaptive) const {
	if (!enabled)
		return;
	if (!absolute(directory) || directory == "/" || (!clock_file.empty() && !absolute(clock_file)) ||
	    !valid_grant_identifier(tenant))
		throw Error("invalid plan_permits directory, clock file or tenant");
	if (resident_adaptive)
		policy(resident);
	else {
		if (!resident.id.empty() || !resident.attempt.empty() || resident.generation)
			throw Error("resident permit requires adaptive causality");
		validate_grant_site(authority, site, cluster_uid, rack, domains, topology_version);
	}
}

std::unique_ptr<agent::policy::ActivationPermit> PermitIssuer::bind(const agent::FactOptions& facts,
                                                                    const PlanBinding& binding) const {
	if (!permits.enabled || !facts.adaptive)
		return {};
	return std::make_unique<RemotePermit>(*this, facts, binding);
}
}  // namespace etrace::capture
