#include <format>

#include "agent/exporter/grpc.h"
#include "agent/exporter/otlp.h"
#include "agent/exporter/pyroscope.h"
#include "agent/plugin.h"
#include "agent/processor/container.h"
#include "agent/processor/symbolize.h"
#include "agent/source/offcpu/source.h"

namespace etrace::agent {

namespace {
offcpu::Options source_options(const config::Plugin& cfg) {
	if (cfg.driver != "offcpu")
		throw Error(std::format("unknown source \"{}\", available: [offcpu]", cfg.driver));
	return cfg.options_as<offcpu::Options>();
}
}  // namespace

void validate_source(const config::Plugin& cfg) {
	source_options(cfg);
}

std::unique_ptr<Source> new_source(const config::Plugin& cfg, Deps deps) {
	return std::make_unique<offcpu::Source>(source_options(cfg), deps);
}

std::unique_ptr<Processor> new_processor(const config::Plugin& cfg, Deps deps) {
	if (cfg.driver == "container") {
		return std::make_unique<container::Processor>(deps.proc_root, cfg.options_as<container::Options>());
	}
	if (cfg.driver == "symbolize") {
		return symbolize::Processor::from_options(cfg.options_as<symbolize::Options>(), deps);
	}
	throw Error(std::format("unknown processor \"{}\", available: [container symbolize]", cfg.driver));
}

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
