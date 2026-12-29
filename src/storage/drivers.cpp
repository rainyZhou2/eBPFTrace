#include "storage/drivers.h"

#include <format>

#include "storage/clickhouse/clickhouse.h"
#include "storage/memory/memory.h"

namespace etrace::storage {

bool supports_causality(const config::Plugin& cfg) {
	return cfg.driver == "clickhouse" && cfg.options_as<clickhouse::Options>().causality_enabled;
}

void verify_causality_schema(const config::Plugin& cfg) {
	if (!supports_causality(cfg))
		throw Error("storage does not support causality");
	const auto options = cfg.options_as<clickhouse::Options>();
	if (options.auto_migrate)
		throw Error("read-only checks require auto_migrate disabled");
	clickhouse::Store store(options);
	store.verify_schema();
}

std::unique_ptr<Store> open(const config::Plugin& cfg) {
	if (cfg.driver == "memory") {
		return std::make_unique<memory::Store>(cfg.options_as<memory::Options>());
	}
	if (cfg.driver == "clickhouse") {
		return std::make_unique<clickhouse::Store>(cfg.options_as<clickhouse::Options>());
	}
	throw Error(std::format("unknown storage driver \"{}\", available: [clickhouse memory]", cfg.driver));
}

}  // namespace etrace::storage
