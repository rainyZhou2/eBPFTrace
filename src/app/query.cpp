#include "app/query.h"

#include <array>
#include <filesystem>
#include <fstream>
#include <set>
#include <tuple>
#include <utility>

#include "platform/lifecycle.h"
#include "query/diagnosis.h"
#include "query/http.h"
#include "query/service.h"
#include "query/ui.h"
#include "storage/drivers.h"
#include "tracing/tracing.h"

namespace etrace::app::query {

namespace {

void append_scopes(const std::string& file, etrace::query::AuthConfig& auth) {
	if (!std::filesystem::path(file).is_absolute() || file.find('\0') != std::string::npos ||
	    !std::filesystem::is_regular_file(file))
		throw Error("query auth: scoped token file must be an absolute regular file");
	std::ifstream input(file, std::ios::binary);
	std::array<char, 65537> bytes;
	input.read(bytes.data(), bytes.size());
	if (!input.eof() || input.bad() || input.gcount() <= 0)
		throw Error("query auth: missing, unreadable or oversized scoped token file");
	std::vector<etrace::query::AccessScope> scopes;
	try {
		const auto docs = YAML::LoadAll(std::string(bytes.data(), input.gcount()));
		if (docs.size() != 1 || !docs[0].IsMap() || docs[0].size() != 1 || !docs[0]["scoped_tokens"])
			throw Error("invalid scope document");
		const auto list = docs[0]["scoped_tokens"];
		if (!list.IsSequence() || !list.size() || list.size() > 256)
			throw Error("invalid scope list");
		for (const auto& item : list) {
			std::set<std::string> keys;
			for (const auto& pair : item)
				if (!keys.insert(pair.first.Scalar()).second)
					throw Error("duplicate scope key");
		}
		config::decode(list, scopes, "scoped_tokens");
	} catch (const std::exception&) {
		throw Error("query auth: invalid scoped token file");
	}
	for (auto& scope : scopes) {
		if (scope.tenant.empty() || scope.jobs.size() != 1 || scope.cross_job_impacts)
			throw Error("query auth: mounted scope requires a tenant and a single job");
		auth.scoped_tokens.push_back(std::move(scope));
	}
}

}  // namespace

void decode_fields(config::Fields& f, Config& c) {
	std::vector<std::string> files;
	f("scoped_token_files", files)("site_routes", c.site_routes);
	decode_common(f, c.common);
	f("http", c.http)("max_range", c.max_range)("trace_lookback", c.trace_lookback)(
	        "max_chain_depth", c.max_chain_depth)("max_events", c.max_events)(
	        "trust_forwarded_for", c.trust_forwarded_for)("auth", c.auth)("rate_limit", c.rate_limit)(
	        "storage", c.storage)("trace_backend", c.trace_backend)("causality_tenant", c.causality_tenant)(
	        "simulation_calibrations", c.simulation_calibrations)("persist_calibrations", c.persist_calibrations)(
	        "simulation", c.simulation);
	if (files.size() > 128)
		throw Error("query auth: too many scoped token files");
	for (const auto& file : files)
		append_scopes(file, c.auth);
}

void Config::validate() const {
	if (!site_routes.empty() && causality_tenant.empty())
		throw Error("site routes require a causality tenant");
	static_cast<void>(etrace::query::SiteDirectory(site_routes));
	if (storage.driver.empty()) {
		throw Error("storage.driver is required");
	}
	tls::validate_server(http.tls);
	auto effective = auth;
	effective.allow_mtls = http.tls.enabled && http.tls.require_client_cert && auth.scoped_tokens.empty();
	effective.check();
	for (const auto& scope : auth.scoped_tokens)
		if (!scope.tenant.empty() && scope.tenant != causality_tenant)
			throw Error("query auth: scoped tenant mismatch");
	rate_limit.validate();
	simulation.validate();
	if ((simulation.publish_predictions && causality_tenant.empty()) ||
	    (!simulation.active_digests.empty() && !persist_calibrations))
		throw Error("simulation publication requires tenant scope and persisted references require storage");
	if (simulation_calibrations.size() > 256 ||
	    ((!simulation_calibrations.empty() || persist_calibrations) && causality_tenant.empty()))
		throw Error("simulation calibrations require a tenant and at most 256 entries");
	std::set<std::tuple<std::string, uint64_t, std::string>> bound;
	for (const auto& cal : simulation_calibrations) {
		cal.validate();
		if (cal.model_version == 2 && cal.validation.tenant != causality_tenant)
			throw Error("simulation calibration tenant mismatch");
		if (!bound.emplace(cal.diagnosis_id, cal.revision, cal.scenario_key()).second)
			throw Error("duplicate graph calibration");
	}
	if (!causality_tenant.empty() && (causality_tenant.size() > 128 || !storage::supports_causality(storage) ||
	                                  auth.allow_unauthenticated || !http.tls.enabled)) {
		throw Error("diagnosis API requires tenant-scoped authentication, TLS and enabled ClickHouse storage");
	}
}

void verify_storage(const Config& cfg) {
	if (cfg.causality_tenant.empty())
		throw Error("schema verification requires a causality tenant");
	storage::verify_causality_schema(cfg.storage);
}

void run(std::stop_token st, const Config& cfg) {
	auto log = log::make(cfg.common.log, "etrace-query");
	telemetry::Registry reg;
	auto store = storage::open(cfg.storage);
	auto backend = tracing::open(cfg.trace_backend, store.get());

	etrace::query::Service svc(*store);
	auto auth_config = cfg.auth;
	auth_config.allow_mtls =
	        cfg.http.tls.enabled && cfg.http.tls.require_client_cert && cfg.auth.scoped_tokens.empty();
	etrace::query::HandlerOptions handler_options{
	        etrace::query::HandlerConfig{cfg.max_range, 15min, cfg.trace_lookback, cfg.max_chain_depth,
	                                     cfg.max_events},
	        std::move(auth_config), cfg.rate_limit, cfg.trust_forwarded_for};
	if (handler_options.auth.allow_unauthenticated) {
		log.warn("query authentication is disabled");
	} else if (handler_options.auth.allow_mtls) {
		log.info("query authentication uses client certificates");
	}
	etrace::query::Handler handler(svc, backend.get(), std::move(handler_options), log);
	etrace::query::SiteDirectory sites(cfg.site_routes);
	http::Server srv("query-http", cfg.http, log);
	handler.routes(srv.server());
	sites.routes(srv.server(), handler.auth());
	std::optional<etrace::query::DiagnosisRoutes> diagnoses;
	if (!cfg.causality_tenant.empty()) {
		diagnoses.emplace(dynamic_cast<causality::Repository&>(*store), cfg.causality_tenant, log,
		                  handler.auth(), cfg.simulation_calibrations, cfg.persist_calibrations, cfg.simulation,
		                  &reg, &dynamic_cast<storage::EvidenceReader&>(*store));
		diagnoses->routes(srv.server());
	}
	etrace::query::ui::routes(srv.server());

	telemetry::Admin admin(cfg.common.admin, reg, log);
	admin.add_readiness_check("storage", [&](Duration timeout) { store->ping(timeout); });

	log.info("query starting", {{"storage", cfg.storage.driver}, {"version", version}});
	lifecycle::FuncComponent admin_c("admin", [&](std::stop_token s) { admin.run(s); });
	lifecycle::FuncComponent http_c("query-http", [&](std::stop_token s) { srv.run(s); });
	lifecycle::run(st, cfg.common.shutdown_timeout, {&admin_c, &http_c}, {[&] { store->close(); }});
}

}  // namespace etrace::app::query
