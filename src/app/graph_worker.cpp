#include "app/graph_worker.h"

#include "graph_worker/worker.h"
#include "platform/lifecycle.h"
#include "storage/drivers.h"

namespace etrace::app::graph_worker {

void decode_fields(config::Fields& f, Config& c) {
	decode_common(f, c.common);
	f("storage", c.storage)("tenant", c.tenant)("poll_interval", c.poll_interval)(
	        "max_events", c.budget.max_events)("max_edges", c.budget.max_edges)("max_input_bytes",
	                                                                            c.budget.max_input_bytes);
}

void Config::validate() const {
	if (tenant.empty() || tenant.size() > 128 || !storage::supports_causality(storage)) {
		throw Error("graph worker requires a tenant and enabled ClickHouse causality storage");
	}
	if (poll_interval < 100ms || poll_interval > 1min || budget.max_events == 0 || budget.max_events > 50000 ||
	    budget.max_edges == 0 || budget.max_edges > 100000 || budget.max_input_bytes == 0 ||
	    budget.max_input_bytes > 32 * 1024 * 1024) {
		throw Error("invalid graph worker budget");
	}
}

void run(std::stop_token stop, const Config& c) {
	auto log = log::make(c.common.log, "etrace-graph-worker");
	auto storage = storage::open(c.storage);
	auto& repository = dynamic_cast<causality::Repository&>(*storage);
	telemetry::Registry registry;
	telemetry::Admin admin(c.common.admin, registry, log);
	admin.add_readiness_check("storage", [&](Duration timeout) { storage->ping(timeout); });
	lifecycle::FuncComponent worker("graph-worker", [&](std::stop_token st) {
		causality::run_worker(st, repository, c.tenant, c.poll_interval, c.budget, log);
	});
	lifecycle::FuncComponent health("admin", [&](std::stop_token st) { admin.run(st); });
	lifecycle::run(stop, c.common.shutdown_timeout, {&health, &worker}, {[&] { storage->close(); }});
}

}  // namespace etrace::app::graph_worker
