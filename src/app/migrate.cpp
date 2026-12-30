#include "app/migrate.h"

#include <iostream>
#include <nlohmann/json.hpp>

#include "app/common.h"
#include "platform/digest.h"
#include "storage/clickhouse/clickhouse.h"

namespace etrace::app::migrate {

void decode_fields(config::Fields& f, Config& cfg) {
	f("storage", cfg.storage)("backup_ref", cfg.backup_ref)("fact_routes", cfg.fact_routes);
}

void Config::validate() const {
	if (storage.driver != "clickhouse")
		throw Error("migration requires ClickHouse storage");
	const auto opts = storage.options_as<storage::clickhouse::Options>();
	if (opts.username.empty() || opts.password.empty() || !opts.auto_migrate)
		throw Error("migration requires explicit credentials and auto_migrate enabled");
	if (fact_routes.size() > 64 || (!fact_routes.empty() && (!opts.causality_enabled || opts.update_causal_ttl)))
		throw Error("invalid migration routes or concurrent TTL change");
	if (opts.update_causal_ttl && backup_ref.find_first_not_of(" \t\r\n") == std::string::npos)
		throw Error("retention change requires backup_ref");
}

void run(std::stop_token stop, const Config& cfg) {
	namespace ch = storage::clickhouse;
	auto opts = cfg.storage.options_as<ch::Options>();
	opts.auto_migrate = false;
	auto statements = ch::schema_statements(opts);
	if (!cfg.fact_routes.empty()) {
		auto routes = ch::route_schema(opts);
		statements.insert(statements.end(), routes.begin(), routes.end());
	}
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
		ch::Store store(opts);
		for (const auto& stmt : statements) {
			if (stop.stop_requested())
				throw Error("migration cancelled");
			store.execute(stmt);
			++applied;
		}
		size_t verified = 0;
		for (const auto& route : cfg.fact_routes) {
			ch::copy_route(stop, store, opts, route);
			result["verified_routes"] = ++verified;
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
