#pragma once

#include <stop_token>
#include <string>
#include <vector>

#include "app/common.h"
#include "collector/auth.h"
#include "collector/grpc.h"
#include "collector/service.h"
#include "platform/config.h"
#include "platform/grpc.h"
#include "platform/http.h"

namespace etrace::app::collector {

struct Config {
	Common common;
	grpcx::ServerConfig grpc;
	http::ServerConfig otlp_http;
	std::vector<std::string> tokens;
	bool allow_unauthenticated = false;
	etrace::collector::DedupConfig dedup;
	etrace::collector::Limits limits;
	config::Plugin storage;
	std::string causality_tenant;
	etrace::collector::FactPolicy fact_policy;

	Config() {
		common.admin.listen = ":9432";
		otlp_http.listen.clear();
	}
	void validate() const;
	etrace::collector::AuthConfig auth_config() const;
};

void decode_fields(config::Fields& f, Config& c);

void run(std::stop_token st, const Config& cfg);

}  // namespace etrace::app::collector
