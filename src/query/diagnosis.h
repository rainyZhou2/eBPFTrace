#pragma once

#include <httplib.h>

#include <string>

#include "platform/log.h"
#include "query/auth.h"
#include "query/calibration.h"
#include "storage/causality.h"

namespace etrace::query {

class DiagnosisRoutes {
public:
	DiagnosisRoutes(causality::Repository& repo, std::string tenant, log::Logger log, const Auth& auth,
	                std::vector<Calibration> calibrations, bool persist_calibrations);
	void routes(httplib::Server& server);

private:
	causality::Repository& repo_;
	std::string tenant_;
	log::Logger log_;
	const AccessScope* scope(const httplib::Request& request, std::string_view job, int denial = 403) const;
	const Auth& auth_;
	std::vector<Calibration> calibrations_;
	bool persist_calibrations_;
};

}  // namespace etrace::query
