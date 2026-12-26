#pragma once

#include <cstdint>
#include <optional>
#include <string_view>

#include "platform/time.h"

namespace etrace::agent {
struct FactOptions;
namespace offcpu {
struct Options;
}
}  // namespace etrace::agent

namespace etrace::agent::policy {

enum class ClusterTier : uint8_t {
	custom = 0,
	small = 1,
	medium = 2,
	large = 3,
};

inline constexpr std::string_view kClusterSmall = "small";
inline constexpr std::string_view kClusterMedium = "medium";
inline constexpr std::string_view kClusterLarge = "large";

std::optional<ClusterTier> parse_cluster_tier(std::string_view raw) noexcept;
std::string_view to_string(ClusterTier tier) noexcept;

struct ClusterBudgetPreset {
	ClusterTier tier = ClusterTier::custom;
	uint32_t events_per_second = 5000;
	uint32_t max_active_sources = 8;
	size_t history_capacity = 256;
	Duration probe_cooldown = 5s;
	Duration max_probe_jitter = Duration(0);
	double max_cpu_ratio = 0.25;
	double max_bpf_cpu_ratio = 0.10;
	uint64_t max_rss_bytes = 0;
	uint64_t max_map_bytes = 0;
	uint64_t max_export_bytes_per_second = 0;
	bool require_bpf_measurement = false;

	Duration offcpu_min_block = 1ms;
	Duration offcpu_slow_event{0};
	int offcpu_sample_percent = 100;
	int offcpu_max_events_per_interval = 20000;
	double gpu_max_launch_rate = 20000;
	int unwind_max_processes = 4096;
	Duration unwind_refresh_interval = 1s;
	uint32_t policy_max_unwind_depth = 64;
	uint32_t policy_min_sample_percent = 10;
	double policy_target_event_rate = 5000;
};

ClusterBudgetPreset preset_for_tier(ClusterTier tier) noexcept;

// Deterministic FNV-1a host-seeded jitter so multi-hundred or multi-thousand
// node collective stalls do not expand probes or flush batches in lockstep.
Duration host_probe_jitter(std::string_view host_id, Duration max_jitter) noexcept;

// Applies tier defaults in-place; throws Error if tier name is unrecognized.
void apply_cluster_tier(std::string_view tier_name, FactOptions& out);
void apply_offcpu_cluster_tier(std::string_view tier_name, offcpu::Options& out);

}  // namespace etrace::agent::policy
