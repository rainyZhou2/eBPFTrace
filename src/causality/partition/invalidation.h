#pragma once

#include <cstdint>
#include <map>
#include <set>
#include <string>
#include <string_view>
#include <vector>

namespace etrace::causality::partition {

struct InvalidationResult {
	bool requires_full_solve = false;
	std::set<uint32_t> dirty_leaves;
	std::set<uint32_t> reusable_leaves;
	std::set<std::string> affected_boundaries;
	std::set<std::string> affected_targets;
	std::string full_solve_reason;
};

class PartitionInvalidationIndex {
public:
	PartitionInvalidationIndex(std::string policy_digest, std::string route_digest, std::string ownership_digest,
	                           double max_dirty_leaf_ratio = 0.30);

	void register_leaf(uint32_t leaf_id, const std::vector<std::string>& source_epochs,
	                   const std::vector<std::string>& inbound_ports,
	                   const std::vector<std::string>& outbound_ports, const std::vector<std::string>& target_ids);

	InvalidationResult invalidate(const std::vector<std::string>& updated_source_epochs,
	                              std::string_view current_policy_digest, std::string_view current_route_digest,
	                              std::string_view current_ownership_digest) const;

private:
	struct LeafTopology {
		std::vector<std::string> outbound_ports;
		std::vector<std::string> targets;
	};

	std::string policy_digest_;
	std::string route_digest_;
	std::string ownership_digest_;
	double max_dirty_ratio_;
	std::set<uint32_t> all_leaves_;
	std::map<uint32_t, LeafTopology> leaves_;
	std::map<std::string, std::set<uint32_t>> source_to_leaves_;
	std::map<std::string, std::set<uint32_t>> port_to_consumers_;
};

}  // namespace etrace::causality::partition
