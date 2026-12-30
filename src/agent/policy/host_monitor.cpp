#include "agent/policy/host_monitor.h"

#include <unistd.h>
#include <algorithm>
#include <cmath>
#include <fstream>

#include "agent/policy.h"
#include "platform/error.h"

namespace etrace::agent::policy {

ProcessCounters process_counters(const Traffic& traffic) {
	const long page = ::sysconf(_SC_PAGESIZE);
	uint64_t total, resident;
	if (page <= 0 || !(std::ifstream("/proc/self/statm") >> total >> resident) || !resident ||
	    resident > UINT64_MAX / page)
		throw Error("host budget: cannot read resident memory");
	std::ifstream io("/proc/self/io");
	std::string key;
	uint64_t value;
	std::optional<uint64_t> logical, physical;
	while (io >> key >> value) {
		if (key == "wchar:")
			logical = value;
		if (key == "write_bytes:")
			physical = value;
	}
	const auto cpu = process_cpu_seconds();
	if (!physical || !logical || !std::isfinite(cpu) || cpu <= 0)
		throw Error("host budget: unavailable CPU or I/O counters");
	return {ProcessCounters::Clock::now(), cpu, resident * page, *physical, *logical, traffic.events.load(),
	        traffic.exported.load()};
}

HostResources rates(const ProcessCounters& previous, const ProcessCounters& current) {
	const auto seconds = std::chrono::duration<long double>(current.at - previous.at).count();
	if (!(seconds > 0) || !current.rss_bytes)
		throw Error("host budget: invalid observation");
	auto rate = [seconds](auto before, auto after, unsigned multiplier = 1) {
		if (!(after >= before))
			throw Error("host budget: counter reset");
		const auto result = std::ceil(static_cast<long double>(after - before) * multiplier / seconds);
		return result < UINT64_MAX ? static_cast<uint64_t>(result) : UINT64_MAX;
	};
	return {{.events_per_second = rate(previous.events, current.events),
	         .export_bytes_per_second = rate(previous.exported, current.exported),
	         .rss_bytes = current.rss_bytes,
	         .cpu_millis = rate(previous.cpu_seconds, current.cpu_seconds, 1000)},
	        std::max(rate(previous.logical_writes, current.logical_writes),
	                 rate(previous.physical_writes, current.physical_writes))};
}

HostAction HostPressure::update(ProcessCounters::Clock::time_point now, const HostUsage& usage) {
	if (action_ == HostAction::withdraw)
		return action_;
	if (usage.limited) {
		healthy_.reset();
		if (!exceeded_)
			exceeded_ = now;
		action_ = usage.memory_exceeded || now - *exceeded_ >= 10s ? HostAction::withdraw : HostAction::reduce;
	} else {
		exceeded_.reset();
		if (!healthy_)
			healthy_ = now;
		if (now - *healthy_ >= 10s)
			action_ = HostAction::normal;
	}
	return action_;
}

}  // namespace etrace::agent::policy
