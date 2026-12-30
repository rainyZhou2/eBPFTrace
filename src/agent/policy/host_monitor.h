#pragma once

#include <atomic>
#include <chrono>
#include <optional>

#include "agent/policy/host_budget.h"

namespace etrace::agent::policy {

struct Traffic {
	std::atomic<uint64_t> events{0}, exported{0};
};

struct ProcessCounters {
	using Clock = std::chrono::steady_clock;
	Clock::time_point at;
	double cpu_seconds;
	uint64_t rss_bytes, physical_writes, logical_writes, events, exported;
};

ProcessCounters process_counters(const Traffic& traffic);
HostResources rates(const ProcessCounters& previous, const ProcessCounters& current);

enum class HostAction { normal, reduce, withdraw };

class HostPressure {
public:
	HostAction update(ProcessCounters::Clock::time_point now, const HostUsage& usage);

private:
	std::optional<ProcessCounters::Clock::time_point> exceeded_, healthy_;
	HostAction action_ = HostAction::normal;
};

}  // namespace etrace::agent::policy
