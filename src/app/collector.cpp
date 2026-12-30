#include "app/collector.h"
#include "graph_worker/k8s_lease.h"

#include <algorithm>
#include <utility>

#include "collector/grpc.h"
#include "collector/otlp.h"
#include "platform/lifecycle.h"
#include "platform/sync.h"
#include "storage/drivers.h"
#include "wire/wire.h"

namespace etrace::app::collector {

void decode_fields(config::Fields& f, Config& c) {
	decode_common(f, c.common);
	f("grpc", c.grpc)("otlp_http", c.otlp_http)("tokens", c.tokens)(
	        "allow_unauthenticated", c.allow_unauthenticated)("dedup", c.dedup)("limits", c.limits)(
	        "storage", c.storage)("causality_tenant", c.causality_tenant)("fact_policy", c.fact_policy);
}

etrace::collector::AuthConfig Config::auth_config() const {
	return etrace::collector::AuthConfig{tokens, allow_unauthenticated,
	                                     grpc.tls.enabled && grpc.tls.require_client_cert};
}

void Config::validate() const {
	if (storage.driver.empty()) {
		throw Error("storage.driver is required");
	}
	grpc.validate();
	if (!otlp_http.listen.empty()) {
		tls::validate_server(otlp_http.tls);
	}
	auth_config().validate();
	fact_policy.validate();
	if ((fact_policy.quota_slots || fact_policy.auto_diagnose || !fact_policy.coverage_tokens.empty() ||
	     !fact_policy.evidence_grants.empty()) &&
	    causality_tenant.empty())
		throw Error("fact policy requires authenticated causality tenant");
	for (const auto& grant : fact_policy.evidence_grants)
		if (std::ranges::find(tokens, grant.token) == tokens.end())
			throw Error("evidence requires an explicit ingest token");
	for (const auto& token : fact_policy.coverage_tokens)
		if (token.empty() || std::ranges::find(tokens, token) == tokens.end())
			throw Error("coverage requires an explicit ingest token");
	if (!causality_tenant.empty() && (causality_tenant.size() > 128 || !storage::supports_causality(storage) ||
	                                  allow_unauthenticated || !grpc.tls.enabled)) {
		throw Error(
		        "causality ingest requires tenant-scoped authentication, TLS and enabled ClickHouse storage");
	}
}

void run(std::stop_token st, const Config& cfg) {
	auto log = log::make(cfg.common.log, "etrace-collector");
	telemetry::Registry reg;
	auto store = storage::open(cfg.storage);
	etrace::collector::Service svc(*store, cfg.dedup, cfg.limits, reg, log);
	auto auth_config = cfg.auth_config();
	auto auth = etrace::collector::Auth(auth_config);
	if (auth_config.allow_unauthenticated) {
		log.warn("collector authentication is disabled");
	} else if (auth_config.allow_mtls) {
		log.info("collector authentication uses client certificates");
	}
	auto to_limit = [](int n) { return n > 0 ? static_cast<size_t>(n) : size_t{0}; };
	wire::Limits wire_limits{to_limit(cfg.limits.max_samples_per_batch), to_limit(cfg.limits.max_events_per_batch),
	                         to_limit(cfg.limits.max_frames_per_stack), to_limit(cfg.limits.max_chain_hops)};
	std::unique_ptr<causality::InClusterLeaseHttpClient> leases;
	if (cfg.fact_policy.plan_k8s_enabled)
		leases = std::make_unique<causality::InClusterLeaseHttpClient>(
		        causality::K8sClientConfig{.timeout = 750ms});
	etrace::collector::GrpcHandler handler(
	        svc, auth, wire_limits, log,
	        cfg.causality_tenant.empty() ? nullptr : dynamic_cast<causality::FactWriter*>(store.get()),
	        cfg.causality_tenant, cfg.fact_policy, &reg, leases.get(), leases ? leases->ns() : std::string{});
	etrace::collector::OtlpTraceHandler otlp_handler(*store, std::move(auth),
	                                                 to_limit(cfg.limits.max_spans_per_batch), reg, log);

	grpcx::Server srv(cfg.grpc, log);
	srv.register_service(&handler);
	srv.register_service(&otlp_handler);

	std::unique_ptr<http::Server> http_srv;
	if (!cfg.otlp_http.listen.empty()) {
		http_srv = std::make_unique<http::Server>("collector-otlp-http", cfg.otlp_http, log);
		otlp_handler.routes(http_srv->server());
	}

	telemetry::Admin admin(cfg.common.admin, reg, log);
	admin.add_readiness_check("storage", [&](Duration timeout) { store->ping(timeout); });

	lifecycle::FuncComponent quota("fact-quota", [&](std::stop_token s) { handler.maintain_quota(s); });
	if (cfg.fact_policy.quota_slots)
		admin.add_readiness_check("fact-quota", [&](Duration) {
			if (!handler.fact_ready())
				throw Error("tenant quota lease unavailable");
		});
	lifecycle::FuncComponent health("storage-health", [&](std::stop_token s) {
		do {
			bool ok = true;
			try {
				store->ping(2s);
			} catch (const std::exception&) {
				ok = false;
			}
			srv.set_serving(ok && handler.fact_ready());
		} while (sleep_for(s, 5s));
	});
	lifecycle::FuncComponent admin_c("admin", [&](std::stop_token s) { admin.run(s); });
	lifecycle::FuncComponent grpc_c("grpc", [&](std::stop_token s) { srv.run(s); });
	lifecycle::FuncComponent otlp_http_c("otlp-http", [&](std::stop_token s) { http_srv->run(s); });
	std::vector<lifecycle::Component*> components{&admin_c, &grpc_c, &health};
	if (cfg.fact_policy.quota_slots)
		components.push_back(&quota);
	if (http_srv) {
		components.push_back(&otlp_http_c);
	}

	log.info("collector starting", {{"storage", cfg.storage.driver}, {"version", version}});
	lifecycle::run(st, cfg.common.shutdown_timeout, components, {[&] { store->close(); }});
}

}  // namespace etrace::app::collector
