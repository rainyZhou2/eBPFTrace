#include "causality/partition/invalidation.h"

#include <algorithm>
#include <deque>

namespace etrace::causality::partition {

PartitionInvalidationIndex::PartitionInvalidationIndex(std::string policy_digest, std::string route_digest,
                                                       std::string ownership_digest, double max_dirty_leaf_ratio)
    : policy_digest_(std::move(policy_digest)),
      route_digest_(std::move(route_digest)),
      ownership_digest_(std::move(ownership_digest)),
      max_dirty_ratio_(std::clamp(max_dirty_leaf_ratio, 0.0, 1.0)) {}

void PartitionInvalidationIndex::register_leaf(uint32_t leaf_id, const std::vector<std::string>& source_epochs,
                                               const std::vector<std::string>& inbound_ports,
                                               const std::vector<std::string>& outbound_ports,
                                               const std::vector<std::string>& target_ids) {
	all_leaves_.insert(leaf_id);
	auto& topo = leaves_[leaf_id];
	topo.outbound_ports = outbound_ports;
	topo.targets = target_ids;

	for (const auto& src : source_epochs)
		source_to_leaves_[src].insert(leaf_id);
	for (const auto& port : inbound_ports)
		port_to_consumers_[port].insert(leaf_id);
}

InvalidationResult PartitionInvalidationIndex::invalidate(const std::vector<std::string>& updated_source_epochs,
                                                          std::string_view current_policy_digest,
                                                          std::string_view current_route_digest,
                                                          std::string_view current_ownership_digest) const {
	InvalidationResult out;
	if (all_leaves_.empty()) {
		out.requires_full_solve = true;
		out.full_solve_reason = "empty_partition_index";
		return out;
	}
	if (current_policy_digest != policy_digest_ || current_route_digest != route_digest_ ||
	    current_ownership_digest != ownership_digest_) {
		out.requires_full_solve = true;
		out.dirty_leaves = all_leaves_;
		out.full_solve_reason = "policy_route_or_ownership_changed";
		return out;
	}

	std::deque<uint32_t> queue;
	for (const auto& src : updated_source_epochs) {
		const auto it = source_to_leaves_.find(src);
		if (it == source_to_leaves_.end()) {
			out.requires_full_solve = true;
			out.dirty_leaves = all_leaves_;
			out.full_solve_reason = "unindexed_late_source_epoch";
			return out;
		}
		for (uint32_t leaf : it->second) {
			if (out.dirty_leaves.insert(leaf).second)
				queue.push_back(leaf);
		}
	}

	while (!queue.empty()) {
		const uint32_t leaf = queue.front();
		queue.pop_front();
		const auto lit = leaves_.find(leaf);
		if (lit == leaves_.end())
			continue;
		for (const auto& target : lit->second.targets)
			out.affected_targets.insert(target);
		for (const auto& port : lit->second.outbound_ports) {
			out.affected_boundaries.insert(port);
			if (const auto cit = port_to_consumers_.find(port); cit != port_to_consumers_.end()) {
				for (uint32_t downstream : cit->second) {
					if (out.dirty_leaves.insert(downstream).second)
						queue.push_back(downstream);
				}
			}
		}
	}

	const double dirty_ratio =
	        static_cast<double>(out.dirty_leaves.size()) / static_cast<double>(all_leaves_.size());
	if (dirty_ratio > max_dirty_ratio_) {
		out.requires_full_solve = true;
		out.dirty_leaves = all_leaves_;
		out.full_solve_reason = "dirty_leaf_ratio_exceeded";
		return out;
	}

	for (uint32_t leaf : all_leaves_) {
		if (!out.dirty_leaves.contains(leaf))
			out.reusable_leaves.insert(leaf);
	}
	return out;
}

}  // namespace etrace::causality::partition
