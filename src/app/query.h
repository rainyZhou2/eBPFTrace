#pragma once

#include <stop_token>

#include "app/common.h"
#include "platform/config.h"
#include "platform/http.h"
#include "platform/ratelimit.h"
#include "query/auth.h"
#include "query/calibration.h"
#include "query/site_directory.h"

namespace etrace::app::query {

struct Config {
	Common common;
	http::ServerConfig http;
	Duration max_range = 7 * 24h;
	Duration trace_lookback = 24h;
	int max_chain_depth = 4;
	int max_events = 5000;
	bool trust_forwarded_for = false;
	etrace::query::AuthConfig auth;
	ratelimit::Policy rate_limit;
	config::Plugin storage;
	std::string causality_tenant;
	std::vector<etrace::query::SiteRoute> site_routes;
	bool persist_calibrations = false;
	etrace::query::SimulationPolicy simulation;
	std::vector<etrace::query::Calibration> simulation_calibrations;
	config::Plugin trace_backend;

	Config() { common.admin.listen = ":9433"; }
	void validate() const;
};

void decode_fields(config::Fields& f, Config& c);

void verify_storage(const Config& cfg);
void run(std::stop_token st, const Config& cfg);

}  // namespace etrace::app::query
