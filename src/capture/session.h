#pragma once

#include "agent/delivery/facts.h"
#include "capture/batch_tap.h"
#include "capture/local_config.h"

namespace etrace::capture {

class Unavailable : public Error {
public:
	using Error::Error;
};

class LocalPlanStore;
std::unique_ptr<agent::delivery::Facts> local_delivery(Append append, size_t limit, LocalPlanStore* plans);

struct Request {
	std::string host, tenant = "local", job, version, out, run_manifest;
	int rank = -1;
	Duration duration = 30s, interval = 1s;
	agent::offcpu::Options profile;
	bool require_linux = false, require_gpu = false;
	std::string sdk_socket;
	agent::policy::HostBudgetConfig host_budget;
};

struct Result {
	doctor::Window window;
	std::string digest;
	bool partial = false;
};

Result record(std::stop_token stop, const Request& request, agent::Deps deps, agent::ProcessorChain& processors,
              storage::Writer* downstream = nullptr);
void local_agent(std::stop_token stop, const LocalConfig& config, const std::string& version, agent::Deps deps);

}  // namespace etrace::capture
