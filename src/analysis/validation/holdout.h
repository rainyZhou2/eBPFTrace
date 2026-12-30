#pragma once

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "causality/v1/diagnosis.pb.h"

namespace etrace::causality::validation {
using Exposure = std::pair<uint32_t, uint32_t>;
inline constexpr uint32_t kMinRuns = 5;
inline constexpr uint32_t kMaxRuns = 128;

struct LaunchProof {
	std::string machine_id, incident_family, parent_incident, pair_order;
	bool rollback_verified = false;
};

struct PairedRun {
	std::string run_id, time_block, job_id;
	uint64_t unmonitored_ns = 0, control_ns = 0, scenario_ns = 0;
	bool warmup = false;
	std::string discard_reason;
	std::optional<uint64_t> recoverable_idle_ns;
	Exposure exposure{};
	std::optional<LaunchProof> launch;
};

struct Experiment {
	Exposure target{};
	uint64_t resolution_ns = 0, clock_error_ns = 0, noise_ns = 0;
	bool idle_model = false;
	std::vector<PairedRun> training, holdout;
	uint32_t minimum_release_pairs = 0;
};

struct RunCounts {
	uint32_t included = 0, warmup = 0, auxiliary = 0;
	std::map<std::string, uint32_t> discarded;
};

struct Assessment {
	v1::SimulationValidation stats;
	std::string rejection, assumption;
	std::optional<int64_t> recoverable_idle_ns;
};

// Each run is a complete paired launch. Scope, approvals and publication stay with the caller.
class Holdout {
public:
	Holdout(const Experiment& experiment, double max_relative_error);
	const std::string& rejection() const { return rejection_; }
	const RunCounts& training_counts() const { return training_; }
	const RunCounts& holdout_counts() const { return holdout_; }
	std::optional<uint64_t> baseline_ns() const;
	Assessment evaluate(uint64_t predicted_baseline_ns, int64_t signed_delta_ns) const;

private:
	std::string rejection_;
	RunCounts training_, holdout_;
	double limit_, train_baseline_ = 0, test_baseline_ = 0, fitted_cost_ = 0, test_cost_ = 0, measured_ = 0;
	bool affine_ = false;
	uint64_t noise_band_ns_ = 0;
	std::vector<int64_t> differences_;
	std::optional<int64_t> idle_;
};
}  // namespace etrace::causality::validation
