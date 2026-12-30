#pragma once

#include <stop_token>
#include "platform/config.h"
#include "storage/clickhouse/routing.h"

namespace etrace::app::migrate {

struct Config {
	config::Plugin storage;
	std::string backup_ref;
	std::vector<storage::clickhouse::RouteSlice> fact_routes;
	void validate() const;
};

void decode_fields(config::Fields& f, Config& cfg);
void run(std::stop_token stop, const Config& cfg);

}  // namespace etrace::app::migrate
