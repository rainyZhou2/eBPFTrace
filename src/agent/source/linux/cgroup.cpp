#include "agent/source/linux/cgroup.h"

#include <sys/stat.h>

#include <algorithm>
#include <charconv>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <utility>

#include "agent/processor/container.h"

namespace etrace::agent::linux_source {
namespace {
namespace fs = std::filesystem;

std::string read_value(const fs::path& path, std::string_view prefix = {}) {
	std::ifstream stream(path);
	char line[4097];
	for (int i = 0; i < 256 && stream.getline(line, sizeof(line)); ++i) {
		std::string_view value(line);
		if (value.starts_with(prefix)) {
			return std::string(value.substr(prefix.size()));
		}
	}
	return {};
}

fs::path hierarchy_path(const fs::path& process, const fs::path& root) {
	const fs::path relative = read_value(process / "cgroup", "0::");
	if (!relative.is_absolute() || std::ranges::find(relative, "..") != relative.end())
		return {};
	auto dir = (root / relative.relative_path()).lexically_normal();
	if (dir.filename().empty())
		dir = dir.parent_path();
	return dir;
}

bool parse_number(std::string_view text, uint64_t& out) {
	const auto end = text.data() + text.size();
	auto result = std::from_chars(text.data(), end, out);
	return result.ec == std::errc{} && result.ptr == end;
}

}  // namespace

std::optional<QuotaCounters> parse_quota(std::string_view maximum, std::string_view stats) {
	QuotaCounters out{};
	std::istringstream max_fields{std::string(maximum)};
	std::string quota, period, extra;
	if (!(max_fields >> quota >> period) || max_fields >> extra || !parse_number(quota, out.quota_us) ||
	    !parse_number(period, out.period_us) || !out.quota_us || !out.period_us) {
		return {};
	}
	std::istringstream fields{std::string(stats)};
	std::string key, value;
	bool count = false, time = false;
	while (fields >> key >> value) {
		if (key == "nr_throttled") {
			count = parse_number(value, out.count);
		} else if (key == "throttled_usec") {
			time = parse_number(value, out.throttled_us);
		}
	}
	return count && time ? std::optional{out} : std::nullopt;
}

QuotaSampler::QuotaSampler(std::string proc_root, std::string cgroup_root)
    : proc_root_(std::move(proc_root)), cgroup_root_(std::move(cgroup_root)) {}

Membership QuotaSampler::membership(uint32_t pid) const {
	auto dir = hierarchy_path(fs::path(proc_root_) / std::to_string(pid), cgroup_root_);
	struct stat st{};
	if (dir.empty() || stat(dir.c_str(), &st) || !S_ISDIR(st.st_mode))
		return {};
	std::istringstream path(dir.lexically_relative(cgroup_root_).string());
	auto [container, pod] = container::parse_cgroup(path);
	return {static_cast<uint64_t>(st.st_ino), std::move(container), std::move(pod)};
}

std::vector<QuotaSample> QuotaSampler::poll(uint32_t pid, uint64_t now) {
	std::vector<QuotaSample> samples;
	const auto process = fs::path(proc_root_) / std::to_string(pid);
	const fs::path root = cgroup_root_;
	auto dir = hierarchy_path(process, root);
	if (dir.empty())
		return samples;
	const auto affinity = read_value(process / "status", "Cpus_allowed_list:\t");
	for (unsigned depth = 0; depth < 32 && dir != root.parent_path(); ++depth, dir = dir.parent_path()) {
		struct stat statbuf{};
		if (stat(dir.c_str(), &statbuf) != 0) {
			break;
		}
		auto maximum = read_value(dir / "cpu.max");
		std::ifstream stats(dir / "cpu.stat");
		char text[4096];
		stats.read(text, sizeof(text));
		auto counters = parse_quota(maximum, {text, static_cast<size_t>(stats.gcount())});
		auto id = static_cast<uint64_t>(statbuf.st_ino);
		if (!counters) {
			previous_.erase(id);
			continue;
		}
		if (previous_.size() >= 1024 && !previous_.contains(id)) {
			previous_.erase(previous_.begin());
		}
		auto old = previous_.find(id);
		if (old != previous_.end() && now > old->second.ts && now - old->second.ts <= 5000000000ULL) {
			auto before = old->second.counters;
			if (before.quota_us == counters->quota_us && before.period_us == counters->period_us &&
			    counters->count >= before.count && counters->throttled_us > before.throttled_us) {
				auto delta = *counters;
				delta.count -= before.count;
				delta.throttled_us -= before.throttled_us;
				samples.push_back({id, old->second.ts, now, delta,
				                   read_value(dir / "cpuset.cpus.effective"), affinity});
			}
		}
		previous_.insert_or_assign(id, Snapshot{now, *counters});
	}
	return samples;
}

}  // namespace etrace::agent::linux_source
