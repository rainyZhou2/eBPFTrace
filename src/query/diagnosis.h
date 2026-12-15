#pragma once

#include <httplib.h>

#include <string>

#include "platform/log.h"
#include "query/calibration.h"
#include "storage/causality.h"

namespace etrace::query {

class DiagnosisRoutes {
public:
	DiagnosisRoutes(causality::Repository& repo, std::string tenant, log::Logger log,
	                std::vector<Calibration> calibrations = {});
	void routes(httplib::Server& server);

private:
	causality::Repository& repo_;
	std::string tenant_;
	log::Logger log_;
	std::vector<Calibration> calibrations_;
};

}  // namespace etrace::query
