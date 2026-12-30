#pragma once
#include "causality/partition/execution.h"
#include "causality/v2/partition.pb.h"

namespace etrace::causality::partition {

std::vector<v2::ShardInput> split(const std::vector<DagNode>& graph, std::span<const size_t> owners, size_t shards,
                                  const std::string& snapshot, const SolveBudget& budget);
v2::ShardResult resolve(const v2::ShardInput&, size_t nodes, const std::string& plan, const std::string& input,
                        const SolveBudget& budget);
Path merge(const std::vector<DagNode>& graph, size_t target, std::span<const size_t> owners,
           const std::vector<v2::ShardResult>& results, const SolveBudget& budget, Trial& trial);

}  // namespace etrace::causality::partition
