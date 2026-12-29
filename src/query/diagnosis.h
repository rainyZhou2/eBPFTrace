#pragma once

#include <httplib.h>

#include <string>

#include "platform/log.h"
#include "platform/telemetry.h"
#include "query/auth.h"
#include "query/simulation.h"
#include "storage/causality.h"
#include "storage/evidence.h"

namespace etrace::query {

class DiagnosisRoutes {
public:
	DiagnosisRoutes(causality::Repository& repo, std::string tenant, log::Logger log, const Auth& auth,
	                std::vector<Calibration> calibrations, bool persist_calibrations, SimulationPolicy policy = {},
	                telemetry::Registry* registry = nullptr, storage::EvidenceReader* evidence = nullptr);
	void routes(httplib::Server& server);

private:
	causality::Repository& repo_;
	storage::EvidenceReader* evidence_;
	std::string tenant_;
	log::Logger log_;
	const AccessScope* scope(const httplib::Request& request, std::string_view job, int denial = 403) const;
	const Auth& auth_;
	SimulationService simulations_;
	prometheus::Family<prometheus::Counter>* decisions_;
	prometheus::Family<prometheus::Histogram>* errors_;
};

}  // namespace etrace::query
