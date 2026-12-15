#pragma once

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace etrace::agent::linux_source {

struct QuotaCounters {
	uint64_t quota_us;
	uint64_t period_us;
	uint64_t count;
	uint64_t throttled_us;
};

struct Membership {
	uint64_t id = 0;
	std::string container;
	std::string pod_uid;
};

struct QuotaSample {
	uint64_t id;
	uint64_t begin;
	uint64_t end;
	QuotaCounters delta;
	std::string cpus;
	std::string affinity;
};

std::optional<QuotaCounters> parse_quota(std::string_view maximum, std::string_view stats);

class QuotaSampler {
public:
	explicit QuotaSampler(std::string proc_root, std::string cgroup_root = "/sys/fs/cgroup");
	Membership membership(uint32_t pid) const;
	std::vector<QuotaSample> poll(uint32_t pid, uint64_t now);

private:
	struct Snapshot {
		uint64_t ts;
		QuotaCounters counters;
	};
	std::string proc_root_;
	std::string cgroup_root_;
	std::map<uint64_t, Snapshot> previous_;
};

}  // namespace etrace::agent::linux_source
