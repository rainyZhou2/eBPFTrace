#include <format>

#include "tracing/jaeger.h"
#include "tracing/storage_backend.h"
#include "tracing/tempo.h"
#include "tracing/tracing.h"

namespace etrace::tracing {

void check_http_status(int status) {
	switch (status) {
		case 200:
			return;
		case 404:
			throw NotFound();
		case 401:
		case 403:
			throw PermissionDenied();
		case 206:
			throw PartialResponse();
		default:
			throw Error(std::format("trace backend returned HTTP {}", status));
	}
}

std::unique_ptr<Backend> open(const config::Plugin& cfg, storage::Reader* reader) {
	if (cfg.driver.empty()) {
		return nullptr;
	}
	if (cfg.driver == "jaeger") {
		return std::make_unique<jaeger::Backend>(cfg.options_as<jaeger::Options>());
	}
	if (cfg.driver == "tempo") {
		return std::make_unique<tempo::Backend>(cfg.options_as<tempo::Options>());
	}
	if (cfg.driver == "storage") {
		cfg.options_as<store::Options>();
		if (!reader) {
			throw Error("trace backend \"storage\" requires a storage reader");
		}
		return std::make_unique<store::Backend>(*reader);
	}
	throw Error(std::format("unknown trace backend \"{}\", available: [jaeger storage tempo]", cfg.driver));
}

}  // namespace etrace::tracing
