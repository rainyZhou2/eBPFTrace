#include "app/migrate.h"

#include <iostream>
#include <nlohmann/json.hpp>

#include "app/common.h"
#include "platform/digest.h"
#include "storage/clickhouse/clickhouse.h"

namespace etrace::app::migrate {

void decode_fields(config::Fields& f, Config& cfg) {
	f("storage", cfg.storage)("backup_ref", cfg.backup_ref);
}

void Config::validate() const {
	if (storage.driver != "clickhouse")
		throw Error("migration requires ClickHouse storage");
	const auto opts = storage.options_as<storage::clickhouse::Options>();
	if (opts.username.empty() || opts.password.empty() || !opts.auto_migrate)
		throw Error("migration requires explicit credentials and auto_migrate enabled");
	if (opts.update_causal_ttl && backup_ref.find_first_not_of(" \t\r\n") == std::string::npos)
		throw Error("retention change requires backup_ref");
}

void run(std::stop_token stop, const Config& cfg) {
	namespace ch = storage::clickhouse;
	auto opts = cfg.storage.options_as<ch::Options>();
	opts.auto_migrate = false;
	const auto statements = ch::schema_statements(opts);
	std::string schema;
	for (const auto& stmt : statements)
		schema += stmt + ";\n";
	nlohmann::json result{{"action", "migrate"},
	                      {"schema_version", sha256_hex(schema)},
	                      {"database", opts.database},
	                      {"user", opts.username},
	                      {"version", version},
	                      {"statements", statements.size()},
	                      {"update_causal_ttl", opts.update_causal_ttl}};
	size_t applied = 0;
	try {
		ch::Store store(std::move(opts));
		for (const auto& stmt : statements) {
			if (stop.stop_requested())
				throw Error("migration cancelled");
			store.execute(stmt);
			++applied;
		}
		store.ping(5s);
	} catch (const std::exception&) {
		result["completed_statements"] = applied;
		result["status"] = stop.stop_requested() ? "cancelled" : "failed";
		std::cerr << result.dump() << '\n';
		throw Error(
		        "schema migration did not complete, check ClickHouse connectivity, permissions and DDL logs");
	}
	result["status"] = "succeeded";
	std::cout << result.dump() << '\n';
}
}  // namespace etrace::app::migrate
