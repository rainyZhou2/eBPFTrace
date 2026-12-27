#pragma once

#include "query/calibration.h"
#include "storage/causality.h"

namespace etrace::query {

struct HistoricalSimulation {
	causality::v1::Simulation prediction;
	std::string invalidation_reason;
};

class SimulationService {
public:
	SimulationService(causality::Repository& repo, std::string tenant, std::vector<Calibration> calibrations,
	                  bool persist_calibrations, SimulationPolicy policy);

	causality::v1::Simulation run(const std::string& id, const causality::v1::Diagnosis& report,
	                              const std::vector<causality::v1::Intervention>& changes,
	                              const causality::SolveBudget& budget) const;
	void validate_impact(const std::string& id, const std::string& job, const std::string& snapshot,
	                     causality::v1::ImpactTarget& target, const causality::SolveBudget& budget) const;
	std::vector<HistoricalSimulation> history(const std::string& id, uint64_t revision,
	                                          const std::string& scenario_key) const;

private:
	causality::Repository& repo_;
	std::string tenant_;
	std::vector<Calibration> calibrations_;
	bool persist_calibrations_;
	SimulationPolicy policy_;

	std::optional<Calibration> calibration(const std::string& id, uint64_t revision,
	                                       const std::string& scenario_key) const;
};

}  // namespace etrace::query
