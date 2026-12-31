#pragma once

#include <cstddef>
#include <cstdint>
#include <deque>
#include <map>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace etrace::causality {

struct ResourceVector {
	uint32_t cpu_millicores = 0;
	uint64_t memory_bytes = 0;
	uint32_t events_per_second = 0;
	uint64_t bytes_per_second = 0;

	bool fits_within(const ResourceVector& available) const noexcept;
	void add_from(const ResourceVector& other) noexcept;
	void subtract_from(ResourceVector& available) const noexcept;
};

struct HierarchicalLimits {
	uint32_t global = 80;
	uint32_t cluster = 4;
	uint32_t rack = 2;
	uint32_t tenant_in_cluster = 2;
	uint32_t host = 1;
	ResourceVector host_resource_cap{
	        .cpu_millicores = 200,
	        .memory_bytes = 256ULL << 20,
	        .events_per_second = 10000,
	        .bytes_per_second = 2ULL << 20,
	};
};

struct StormCandidate {
	std::string request_id;
	std::string tenant;
	std::string cluster_uid;
	std::string rack_id;
	std::vector<std::string> extra_fault_domains;
	std::string job_attempt;
	std::string host_id;
	std::string cause_family;
	int64_t time_bucket = 0;
	uint64_t binding_generation = 0;
	double score = 0.0;
	uint32_t wait_rounds = 0;
	int64_t requested_ttl_ns = 20000000000LL;
	ResourceVector resources{};
	std::vector<std::string> affected_targets;
};

struct DomainOccupancy {
	uint32_t global_used = 0;
	std::map<std::string, uint32_t> cluster_used;
	std::map<std::string, uint32_t> domain_used;
	std::map<std::pair<std::string, std::string>, uint32_t> tenant_cluster_used;
	std::map<std::string, uint32_t> host_used;
	std::map<std::string, ResourceVector> host_resources_used;
};

bool can_admit_candidate(const StormCandidate& candidate, const HierarchicalLimits& limits,
                         const DomainOccupancy& occupancy);

void apply_candidate_occupancy(const StormCandidate& candidate, DomainOccupancy& occupancy);

std::vector<StormCandidate> plan_hierarchical_admissions(std::span<const StormCandidate> requests,
                                                         const HierarchicalLimits& limits,
                                                         DomainOccupancy occupancy = {},
                                                         const std::map<std::string, uint32_t>& tenant_weights = {});

class TenantCreditScheduler {
public:
	TenantCreditScheduler(uint64_t quantum, uint64_t byte_unit, uint64_t cpu_us_unit, uint64_t event_unit);

	void register_tenant(const std::string& tenant, uint32_t weight, uint64_t cap);
	void replenish_round();
	uint64_t compute_cost(uint64_t read_bytes, uint64_t predicted_cpu_us, uint64_t decoded_events) const noexcept;
	std::optional<uint64_t> try_admit(const std::string& tenant, uint64_t read_bytes, uint64_t predicted_cpu_us,
	                                  uint64_t decoded_events);
	void reconcile(const std::string& tenant, uint64_t reserved_cost, uint64_t actual_bytes, uint64_t actual_cpu_us,
	               uint64_t actual_events);
	uint64_t available_credit(const std::string& tenant) const;

private:
	struct TenantState {
		uint32_t weight = 1;
		uint64_t cap = 1;
		uint64_t credit = 0;
		uint64_t debt = 0;
	};

	uint64_t quantum_;
	uint64_t byte_unit_;
	uint64_t cpu_us_unit_;
	uint64_t event_unit_;
	std::map<std::string, TenantState> tenants_;
	std::deque<std::string> rotation_;
};

}  // namespace etrace::causality
