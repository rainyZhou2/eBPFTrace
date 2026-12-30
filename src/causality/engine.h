#pragma once

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <limits>
#include <optional>
#include <stop_token>
#include <string>
#include <vector>

#include "analysis/counterfactual.h"
#include "causality/v1/diagnosis.pb.h"

namespace etrace::causality {

struct DeviceSource {
	std::string job, host, device;
	uint64_t generation = 0;
	std::string source;
	uint64_t epoch = 0;
	std::string attestor;
	std::string physical_device;
	uint64_t physical_generation = 0;
	std::string sharing;
	std::vector<uint32_t> contexts;
	static constexpr uint64_t default_heartbeat_ttl_ns = 15000000000ULL;
	uint64_t heartbeat_ttl_ns = default_heartbeat_ttl_ns;
	uint64_t owner_begin_ns = 0;
	uint64_t owner_end_ns = 0;
};

struct SolveBudget {
	size_t max_events = 50000;
	size_t max_edges = 100000;
	size_t max_input_bytes = 32 * 1024 * 1024;
	std::stop_token stop;
	std::chrono::steady_clock::time_point deadline = std::chrono::steady_clock::time_point::max();
	std::optional<uint64_t> reference_baseline_ns;
	std::string reference_model;
	size_t max_result_bytes = 8 * 1024 * 1024;
	size_t max_branches = 32;
	size_t max_ranked_causes = 64;
	std::vector<DeviceSource> device_sources;
	std::vector<std::string> trusted_memberships;
	size_t max_candidate_scans = 400'000;
	size_t max_witness_bytes = std::numeric_limits<size_t>::max();

	[[nodiscard]] size_t witness_limit() const noexcept {
		return std::min(max_witness_bytes, max_result_bytes / 4);
	}

	[[nodiscard]] bool interrupted() const noexcept {
		return stop.stop_requested() || (deadline != std::chrono::steady_clock::time_point::max() &&
		                                 std::chrono::steady_clock::now() >= deadline);
	}
};

std::string scenario_key(const std::vector<v1::Intervention>& changes, bool holdout = false);

v1::Diagnosis solve(const v1::WindowInput& input, const SolveBudget& budget = {});
v1::Simulation simulate(const v1::WindowInput& input, const std::vector<v1::Intervention>& changes,
                        const CalibrationCheck& calibration, const SolveBudget& budget = {});
v1::Simulation simulate(const v1::WindowInput& input, const std::vector<v1::Intervention>& changes, bool calibrated,
                        const SolveBudget& budget = {});

}  // namespace etrace::causality
