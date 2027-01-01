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

InvalidationResult evaluate_plan_invalidation(const v2::RevisionManifest& root, const v2::PlanManifest& prior,
                                              const v2::PlanManifest& current,
                                              std::span<const v2::LeafGraph> prior_leaves, double max_dirty_ratio) {
	const int count = current.shard_inputs_size();
	if (count <= 0 || prior.tenant() != current.tenant() || prior.diagnosis_id() != current.diagnosis_id() ||
	    prior.revision() != root.revision() || prior.cutoff() != root.cutoff() ||
	    prior.algorithm() != current.algorithm() || prior.request_digest() != current.request_digest() ||
	    prior.segment_size() != current.segment_size() || prior.shard_inputs_size() != count ||
	    root.shard_results_size() != count || prior.row_counts_size() != count ||
	    current.row_counts_size() != count ||
	    (!prior_leaves.empty() && prior_leaves.size() != static_cast<size_t>(count))) {
		return {.requires_full_solve = true, .full_solve_reason = "plan_structure_mismatch"};
	}

	const double clamped_ratio = std::clamp(max_dirty_ratio, 0.0, 1.0);
	const std::string prior_ownership = prior.cluster_uid() + "/" + std::to_string(prior.routing_epoch());
	const std::string current_ownership = current.cluster_uid() + "/" + std::to_string(current.routing_epoch());
	PartitionInvalidationIndex index(prior.policy_digest(), prior.route_digest(), prior_ownership, clamped_ratio);

	std::map<std::string, std::set<int>> resource_shards;
	if (!prior_leaves.empty()) {
		for (int i = 0; i < count; ++i) {
			for (const auto& port : prior_leaves[static_cast<size_t>(i)].sources()) {
				for (const auto& res : port.resources())
					resource_shards[res].insert(i);
			}
		}
	}

	uint64_t changed_rows = 0;
	uint64_t total_rows = 0;
	std::vector<std::string> updated_epochs;
	for (int i = 0; i < count; ++i) {
		if (prior.row_counts(i) > current.max_events()) {
			return {.requires_full_solve = true, .full_solve_reason = "prior_row_limit_exceeded"};
		}
		total_rows += current.row_counts(i);
		const std::string epoch_key = std::to_string(i) + ":" + prior.shard_inputs(i);
		if (current.shard_inputs(i) != prior.shard_inputs(i)) {
			updated_epochs.push_back(epoch_key);
			changed_rows += std::max(current.row_counts(i), prior.row_counts(i));
		}

		std::vector<std::string> inbound;
		std::vector<std::string> outbound;
		if (!prior_leaves.empty()) {
			std::set<std::string> local_sources;
			std::set<std::string> in_set;
			std::set<std::string> out_set;
			for (const auto& port : prior_leaves[static_cast<size_t>(i)].sources()) {
				local_sources.insert(port.id());
				out_set.insert("src:" + port.id());
				for (const auto& res : port.resources()) {
					if (resource_shards[res].size() > 1) {
						in_set.insert("res:" + res);
						out_set.insert("res:" + res);
					}
				}
			}
			for (const auto& port : prior_leaves[static_cast<size_t>(i)].sources()) {
				for (const auto& prereq : port.prerequisites()) {
					if (!local_sources.contains(prereq))
						in_set.insert("src:" + prereq);
				}
			}
			inbound.assign(in_set.begin(), in_set.end());
			outbound.assign(out_set.begin(), out_set.end());
		}
		index.register_leaf(static_cast<uint32_t>(i), {epoch_key}, inbound, outbound,
		                    {current.request_digest()});
	}

	auto res = index.invalidate(updated_epochs, current.policy_digest(), current.route_digest(), current_ownership);
	if (!res.requires_full_solve && total_rows > 0 &&
	    static_cast<double>(changed_rows) > static_cast<double>(total_rows) * clamped_ratio + 1e-12) {
		res.requires_full_solve = true;
		res.reusable_leaves.clear();
		for (int i = 0; i < count; ++i)
			res.dirty_leaves.insert(static_cast<uint32_t>(i));
		res.full_solve_reason = "dirty_row_ratio_exceeded";
	}
	return res;
}

InvalidationResult apply_plan_reuse(const v2::RevisionManifest& root, const v2::PlanManifest& prior,
                                    v2::PlanManifest& current, std::span<const v2::LeafGraph> prior_leaves,
                                    double max_dirty_ratio) {
	auto res = evaluate_plan_invalidation(root, prior, current, prior_leaves, max_dirty_ratio);
	if (res.requires_full_solve)
		return res;
	current.set_previous_cutoff(prior.cutoff());
	current.clear_reuse_results();
	for (int i = 0; i < current.shard_inputs_size(); ++i) {
		const bool reusable = res.reusable_leaves.contains(static_cast<uint32_t>(i));
		current.add_reuse_results(reusable ? root.shard_results(i) : "");
	}
	return res;
}

}  // namespace etrace::causality::partition
