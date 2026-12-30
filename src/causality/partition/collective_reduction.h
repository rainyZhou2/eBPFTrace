#pragma once

#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "causality/partition/execution.h"
#include "core/causality/facts.h"

namespace etrace::causality::partition {

struct ReadinessPlan {
	std::string cut_digest;
	uint64_t generation = 0;
	v1::Predicate predicate = v1::PREDICATE_UNSPECIFIED;
	uint32_t quorum = 0;
	std::vector<uint32_t> required;
	bool truncated = false;
};

struct ReadinessPage {
	std::string cut_digest;
	uint64_t generation = 0;
	uint32_t offset = 0;
	std::vector<v1::AggregateNode::Member> members;
};

struct Readiness {
	Status status = Status::incomplete;
	std::optional<TimeRange> threshold, second_latest;
	std::vector<v1::AggregateNode::Member> candidates;
	std::optional<uint64_t> single_rank_limit_ns;
	std::string digest;
};

// Pages cover disjoint offsets of a sorted membership supplied by the caller.
// The threshold is an observation, without winner, cancellation or prediction authority.
using ReadinessReader = std::function<ReadinessPage(size_t)>;
Readiness reduce_readiness(const ReadinessPlan&, size_t pages, const ReadinessReader&, const SolveBudget&);
Status check_collective(const v1::AggregateNode&, const SolveBudget&);

struct InventoryPages {
	Status status = Status::incomplete;
	std::vector<std::vector<size_t>> pages;
};
InventoryPages partition_inventory(std::span<const DeviceSource>, const SolveBudget&);
}  // namespace etrace::causality::partition
