#pragma once

#include "storage/causality.h"

namespace etrace::causality {
struct FactPartition {
	uint64_t rows = 0, bytes = 0;
	std::string digest;
	bool operator==(const FactPartition&) const = default;
};
struct Inventory {
	std::vector<FactPartition> partitions;
	std::string route;
	bool has_lifetimes = false;
	bool operator==(const Inventory&) const = default;
};
class WindowPartitions {
public:
	virtual ~WindowPartitions() = default;
	virtual Inventory inventory(std::string_view tenant, const Job&, size_t shards, size_t segment) = 0;
	virtual v1::WindowInput load_partition(std::string_view tenant, const Job&, size_t shards, size_t segment,
	                                       size_t index, size_t events, size_t bytes) = 0;
	virtual v1::WindowInput load_sources(std::string_view tenant, const Job&, const std::vector<std::string>&,
	                                     size_t events, size_t bytes) = 0;
};
}  // namespace etrace::causality
