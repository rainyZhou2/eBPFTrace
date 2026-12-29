#pragma once

#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "causality/v1/diagnosis.pb.h"
#include "platform/time.h"

namespace etrace::agent::policy {

enum class CaiState : uint8_t {
	baseline = 0,
	triggered = 1,
	targeted = 2,
	cooldown = 3,
	degraded = 4,
};

const char* to_string(CaiState s);

struct CaiBudget {
	uint32_t max_events_per_second = 5000;
	uint32_t max_active_sources = 8;
	Duration min_dwell = 5s;
	Duration cooldown = 30s;
	Duration max_ttl = 300s;
};

struct CaiTelemetry {
	double cpu_ratio = 0.0;
	double max_cpu_ratio = 0.25;
	double queue_saturation = 0.0;
	double max_queue_saturation = 0.90;
	bool permission_ok = true;
	bool conflict_detected = false;
	bool kill_switch = false;

	uint64_t rss_bytes = 0, max_rss_bytes = 0, map_bytes = 0, max_map_bytes = 0;
	double bpf_cpu_ratio = 0, max_bpf_cpu_ratio = 0.1, ring_saturation = 0;
	uint64_t event_rate = 0, max_event_rate = 0, export_bytes_per_second = 0, max_export_bytes_per_second = 0;
	bool require_bpf_measurement = false;
	bool bpf_runtime_known = false;
	bool allows_expansion() const noexcept { return healthy() && (!require_bpf_measurement || bpf_runtime_known); }
	bool healthy() const noexcept {
		return !kill_switch && permission_ok && !conflict_detected && cpu_ratio <= max_cpu_ratio &&
		       queue_saturation <= max_queue_saturation && ring_saturation <= max_queue_saturation &&
		       (!max_rss_bytes || rss_bytes <= max_rss_bytes) &&
		       (!max_map_bytes || map_bytes <= max_map_bytes) && bpf_cpu_ratio <= max_bpf_cpu_ratio &&
		       (!max_event_rate || event_rate <= max_event_rate) &&
		       (!max_export_bytes_per_second || export_bytes_per_second <= max_export_bytes_per_second);
	}
};

struct CaiAction {
	CaiState state = CaiState::baseline;
	std::vector<std::string> active_sources;
	bool probes_changed = false;
};

// Diagnostic probe state machine with hysteresis, TTL, budget guardrails,
// and kill-switch support (SPEC §11).
class CaiController {
public:
	explicit CaiController(CaiBudget budget = {});

	CaiState state() const noexcept { return state_; }
	bool queue_limited() const noexcept { return queue_limited_; }
	const std::vector<std::string>& active_sources() const noexcept { return active_sources_; }

	CaiAction trigger(std::chrono::steady_clock::time_point now, const causality::v1::ProbePlan& plan,
	                  const CaiTelemetry& telemetry);
	CaiAction tick(std::chrono::steady_clock::time_point now, const CaiTelemetry& telemetry);
	CaiAction cancel(std::chrono::steady_clock::time_point now);

private:
	bool within_budget(std::chrono::steady_clock::time_point now, const CaiTelemetry& telemetry);
	CaiAction enter_degraded(std::chrono::steady_clock::time_point now);
	CaiAction enter_cooldown(std::chrono::steady_clock::time_point now);

	CaiBudget budget_;
	CaiState state_ = CaiState::baseline;
	std::chrono::steady_clock::time_point state_entered_{};
	std::chrono::steady_clock::time_point ttl_deadline_{};
	std::optional<std::chrono::steady_clock::time_point> high_since_, drained_since_;
	bool queue_limited_ = false;
	std::vector<std::string> active_sources_;
};

}  // namespace etrace::agent::policy
