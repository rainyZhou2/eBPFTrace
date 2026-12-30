#include <format>

#include "agent/exporter/grpc.h"
#include "agent/exporter/otlp.h"
#include "agent/exporter/pyroscope.h"
#include "agent/plugin.h"

namespace etrace::agent {

std::unique_ptr<Exporter> new_exporter(const config::Plugin& cfg, Deps) {
	if (cfg.driver == "grpc") {
		return std::make_unique<grpcexp::Exporter>(cfg.options_as<grpcexp::Options>());
	}
	if (cfg.driver == "otlp") {
		return std::make_unique<otlp::Exporter>(cfg.options_as<otlp::Options>());
	}
	if (cfg.driver == "pyroscope") {
		return std::make_unique<pyroscope::Exporter>(cfg.options_as<pyroscope::Options>());
	}
	throw Error(std::format("unknown exporter \"{}\", available: [grpc otlp pyroscope]", cfg.driver));
}

}  // namespace etrace::agent
