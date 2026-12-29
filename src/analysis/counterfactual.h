#pragma once

#include <cstddef>
#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <vector>

namespace etrace::causality {

struct ResourcePoolSpec {
	std::string name;
	size_t capacity = 1;
};

struct SimTask {
	uint64_t duration_ns = 0;
	std::string resource_pool;  // empty means unconstrained
	uint32_t priority = 0;
	std::vector<size_t> prerequisites;
	uint64_t release_ns = 0;
	std::string source;
	uint64_t sequence = 0;
	size_t minimum_ready = 0;
	std::map<size_t, uint64_t> winner_durations{};
	std::optional<uint64_t> timeout_ns{};
	uint64_t timeout_exit_ns = 0;
};

struct SimResult {
	bool valid = false;
	std::string status;
	uint64_t makespan_ns = 0;
	std::vector<uint64_t> start_ns;
	std::vector<uint64_t> finish_ns;
};

struct CalibrationScope {
	std::string tenant;
	std::string job_id;
	std::string target_source;
	uint64_t target_sequence = 0;
	uint64_t revision = 0;
	std::string scenario_key;
	bool holdout = false;
	bool require_complete_model = false;
};

struct CalibrationCheck {
	bool calibrated = false;
	double max_relative_error = 0.10;
	std::optional<uint64_t> observed_baseline_ns;
	std::optional<CalibrationScope> scope;
};

// Deterministic resource-constrained discrete-event simulator for
// counterfactual performance attribution (SPEC §12).
SimResult simulate_discrete_events(const std::vector<SimTask>& tasks, const std::vector<ResourcePoolSpec>& pools,
                                   size_t target, const std::map<size_t, uint64_t>& reductions = {});

bool validate_baseline_calibration(uint64_t predicted_baseline_ns, const CalibrationCheck& check);

}  // namespace etrace::causality
