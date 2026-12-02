#pragma once

#include <stop_token>
#include <string>

#include "app/common.h"
#include "causality/engine.h"
#include "platform/config.h"

namespace etrace::app::graph_worker {

struct Config {
	Common common;
	config::Plugin storage;
	std::string tenant;
	Duration poll_interval = 2s;
	causality::SolveBudget budget;

	Config() { common.admin.listen = ":9434"; }
	void validate() const;
};

void decode_fields(config::Fields& f, Config& c);
void run(std::stop_token stop, const Config& c);

}  // namespace etrace::app::graph_worker
