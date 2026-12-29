#pragma once

#include <stop_token>
#include "platform/config.h"

namespace etrace::app::migrate {

struct Config {
	config::Plugin storage;
	std::string backup_ref;
	void validate() const;
};

void decode_fields(config::Fields& f, Config& cfg);
void run(std::stop_token stop, const Config& cfg);

}  // namespace etrace::app::migrate
