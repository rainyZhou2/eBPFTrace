#include "agent/policy/cluster_profile.h"

#include <format>

#include "agent/fact_options.h"
#include "agent/source/offcpu/options.h"
#include "platform/error.h"

namespace etrace::agent::policy {

std::optional<ClusterTier> parse_cluster_tier(std::string_view raw) noexcept {
	if (raw.empty() || raw == "custom") {
		return ClusterTier::custom;
	}
	if (raw == kClusterSmall) {
		return ClusterTier::small;
	}
	if (raw == kClusterMedium) {
		return ClusterTier::medium;
	}
	if (raw == kClusterLarge) {
		return ClusterTier::large;
	}
	return std::nullopt;
}

std::string_view to_string(ClusterTier tier) noexcept {
	switch (tier) {
		case ClusterTier::small:
			return kClusterSmall;
		case ClusterTier::medium:
			return kClusterMedium;
		case ClusterTier::large:
			return kClusterLarge;
		case ClusterTier::custom:
		default:
			return "custom";
	}
}

ClusterBudgetPreset preset_for_tier(ClusterTier tier) noexcept {
	ClusterBudgetPreset p;
	p.tier = tier;
	switch (tier) {
		case ClusterTier::small:
			// <= 32 nodes: interactive / dedicated training or staging clusters.
			p.events_per_second = 25000;
			p.max_active_sources = 12;
			p.history_capacity = 1024;
			p.probe_cooldown = 3s;
			p.max_probe_jitter = 500ms;
			p.max_cpu_ratio = 0.20;
			p.max_bpf_cpu_ratio = 0.08;
			p.max_rss_bytes = 512ULL << 20;
			p.max_map_bytes = 128ULL << 20;
			p.max_export_bytes_per_second = 16ULL << 20;
			p.require_bpf_measurement = false;

			p.offcpu_min_block = 1ms;
			p.offcpu_slow_event = 10ms;
			p.offcpu_sample_percent = 100;
			p.offcpu_max_events_per_interval = 25000;
			p.gpu_max_launch_rate = 100000;
			p.unwind_max_processes = 4096;
			p.unwind_refresh_interval = 1s;
			p.policy_max_unwind_depth = 64;
			p.policy_min_sample_percent = 25;
			p.policy_target_event_rate = 15000;
			return p;

		case ClusterTier::medium:
			// 32..512 nodes: production multi-node training & inference serving.
			p.events_per_second = 10000;
			p.max_active_sources = 8;
			p.history_capacity = 512;
			p.probe_cooldown = 10s;
			p.max_probe_jitter = 2s;
			p.max_cpu_ratio = 0.10;
			p.max_bpf_cpu_ratio = 0.04;
			p.max_rss_bytes = 384ULL << 20;
			p.max_map_bytes = 96ULL << 20;
			p.max_export_bytes_per_second = 4ULL << 20;
			p.require_bpf_measurement = false;

			p.offcpu_min_block = 1ms;
			p.offcpu_slow_event = 20ms;
			p.offcpu_sample_percent = 50;
			p.offcpu_max_events_per_interval = 10000;
			p.gpu_max_launch_rate = 50000;
			p.unwind_max_processes = 2048;
			p.unwind_refresh_interval = 1s;
			p.policy_max_unwind_depth = 48;
			p.policy_min_sample_percent = 10;
			p.policy_target_event_rate = 5000;
			return p;

		case ClusterTier::large:
			// 512..10,000+ nodes: fleet-wide continuous sentry with strict overhead caps.
			p.events_per_second = 2500;
			p.max_active_sources = 4;
			p.history_capacity = 256;
			p.probe_cooldown = 30s;
			p.max_probe_jitter = 10s;
			p.max_cpu_ratio = 0.05;
			p.max_bpf_cpu_ratio = 0.015;
			p.max_rss_bytes = 256ULL << 20;
			p.max_map_bytes = 64ULL << 20;
			p.max_export_bytes_per_second = 1ULL << 20;
			p.require_bpf_measurement = true;

			p.offcpu_min_block = 2ms;
			p.offcpu_slow_event = 50ms;
			p.offcpu_sample_percent = 10;
			p.offcpu_max_events_per_interval = 2500;
			p.gpu_max_launch_rate = 15000;
			p.unwind_max_processes = 1024;
			p.unwind_refresh_interval = 2s;
			p.policy_max_unwind_depth = 32;
			p.policy_min_sample_percent = 5;
			p.policy_target_event_rate = 1500;
			return p;

		case ClusterTier::custom:
		default:
			return p;
	}
}

Duration host_probe_jitter(std::string_view host_id, Duration max_jitter) noexcept {
	if (max_jitter <= Duration(0) || host_id.empty()) {
		return Duration(0);
	}
	uint64_t h = 0xcbf29ce484222325ULL;
	for (unsigned char c : host_id) {
		h ^= c;
		h *= 0x100000001b3ULL;
	}
	const auto cap_ns = static_cast<uint64_t>(max_jitter.count());
	return Duration(static_cast<int64_t>(h % (cap_ns + 1)));
}

void apply_cluster_tier(std::string_view tier_name, FactOptions& out) {
	auto tier = parse_cluster_tier(tier_name);
	if (!tier) {
		throw Error(
		        std::format("cluster_tier must be {}, {} or {}", kClusterSmall, kClusterMedium, kClusterLarge));
	}
	if (*tier == ClusterTier::custom) {
		return;
	}
	const auto p = preset_for_tier(*tier);
	out.events_per_second = p.events_per_second;
	out.max_active_sources = p.max_active_sources;
	out.history_capacity = p.history_capacity;
	out.probe_cooldown = p.probe_cooldown;
	out.max_probe_jitter = p.max_probe_jitter;
	out.max_cpu_ratio = p.max_cpu_ratio;
	out.max_bpf_cpu_ratio = p.max_bpf_cpu_ratio;
	out.max_rss_bytes = p.max_rss_bytes;
	out.max_map_bytes = p.max_map_bytes;
	out.max_export_bytes_per_second = p.max_export_bytes_per_second;
	out.require_bpf_measurement = p.require_bpf_measurement;
}

void apply_offcpu_cluster_tier(std::string_view tier_name, offcpu::Options& out) {
	auto tier = parse_cluster_tier(tier_name);
	if (!tier) {
		throw Error(
		        std::format("cluster_tier must be {}, {} or {}", kClusterSmall, kClusterMedium, kClusterLarge));
	}
	if (*tier == ClusterTier::custom) {
		return;
	}
	const auto p = preset_for_tier(*tier);
	out.min_block = p.offcpu_min_block;
	out.slow_event = p.offcpu_slow_event;
	out.sample_percent = p.offcpu_sample_percent;
	out.max_events_per_interval = p.offcpu_max_events_per_interval;
	out.gpu.min_wait = p.offcpu_min_block;
	out.gpu.max_launch_rate = p.gpu_max_launch_rate;
	out.unwind.max_processes = p.unwind_max_processes;
	out.unwind.refresh_interval = p.unwind_refresh_interval;
	out.policy.enabled = true;
	out.policy.max_events_per_interval = static_cast<uint32_t>(p.offcpu_max_events_per_interval);
	out.policy.max_unwind_depth = p.policy_max_unwind_depth;
	out.policy.max_sample_percent = static_cast<uint32_t>(p.offcpu_sample_percent);
	out.policy.min_sample_percent = p.policy_min_sample_percent;
	out.policy.target_event_rate = p.policy_target_event_rate;
	out.policy.max_cpu_ratio = p.max_cpu_ratio;
	out.policy.max_bpf_ratio = p.max_bpf_cpu_ratio;
	out.policy.max_processes = static_cast<uint32_t>(p.unwind_max_processes);
}

}  // namespace etrace::agent::policy
