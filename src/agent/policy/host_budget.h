#pragma once

#include <memory>
#include <string>
#include <string_view>

#include "agent/policy/session_budget.h"

namespace etrace::agent::policy {

struct HostResources : SessionResources {
	uint64_t write_bytes_per_second = 0;
	HostResources& operator+=(const HostResources& other);
	HostResources peak(const HostResources& other) const;
	std::string_view exceeds(const HostResources& limit) const;
};

struct HostBudgetConfig {
	std::string directory;
	HostResources capacity, reserve, fixed, base;
	bool enabled() const { return !directory.empty(); }
	void validate() const;
	void check(HostResources demand) const;
};

void decode_fields(config::Fields& fields, HostResources& value);
void decode_fields(config::Fields& fields, HostBudgetConfig& config);

struct HostUsage {
	HostResources committed;
	uint32_t holders = 0;
	bool limited = false;
	std::string_view bottleneck;
	double utilization = 0, mean_10s = 0, mean_60s = 0;
	uint32_t samples = 0;
	bool memory_exceeded = false;
};

// The runtime owner acquires before starting sources, samples from one monitor, and releases after drain.
class HostBudget {
public:
	HostBudget(const HostBudgetConfig& config, std::string_view scope, HostResources demand);
	~HostBudget();
	HostBudget(const HostBudget&) = delete;
	HostBudget& operator=(const HostBudget&) = delete;
	[[nodiscard]] HostUsage observe(HostResources measured);

private:
	struct State;
	std::unique_ptr<State> state_;
};

}  // namespace etrace::agent::policy
