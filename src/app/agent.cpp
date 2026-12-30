#include "app/agent.h"

#include <openssl/evp.h>
#include <unistd.h>

#include <algorithm>
#include <filesystem>
#include <format>
#include <nlohmann/json.hpp>
#include <optional>

#include "agent/exporter/grpc.h"
#include "agent/freeze_file.h"
#include "agent/pipeline.h"
#include "agent/plugin.h"
#include "agent/source/offcpu/budget.h"
#include "agent/source/offcpu/source.h"
#include "platform/digest.h"
#include "platform/hex.h"
#include "platform/lifecycle.h"
#include "platform/spool.h"
#include "platform/sync.h"
#include "platform/telemetry.h"

namespace etrace::app::agent {

namespace {

std::string agent_id(const std::string& node) {
	unsigned char sum[EVP_MAX_MD_SIZE];
	unsigned int n = 0;
	if (EVP_Digest(node.data(), node.size(), sum, &n, EVP_sha256(), nullptr) != 1 || n < 8) {
		throw Error("agent id: sha256 failed");
	}
	return hex_encode(std::span<const uint8_t>(sum, 8));
}

std::vector<etrace::agent::offcpu::Options> host_profiles(const Config& cfg) {
	using namespace etrace::agent;
	std::vector<offcpu::Options> profiles;
	profiles.reserve(cfg.sources.size());
	for (const auto& source : cfg.sources) {
		if (source.driver != "offcpu")
			throw Error("host_budget lacks cost accounting for source " + source.driver);
		profiles.push_back(source.options_as<offcpu::Options>());
	}
	offcpu::apply_host_budget(profiles, cfg.interval, cfg.host_budget.base);
	return profiles;
}

etrace::agent::policy::HostResources host_demand(const Config& cfg) {
	using namespace etrace::agent::policy;
	HostResources demand;
	const auto& base = cfg.host_budget.base;
	if (!base.write_bytes_per_second)
		throw Error("host_budget requires a base write allowance for remote spool");
	auto complete = [](const SessionResources& resources) {
		return resources.events_per_second && resources.export_bytes_per_second && resources.rss_bytes &&
		       resources.map_bytes && resources.cpu_millis && resources.bpf_cpu_millis;
	};
	if (!cfg.sources.empty() && !complete(base))
		throw Error("host_budget requires explicit base resources for profile sources");
	if (cfg.control.enabled()) {
		if (!complete(cfg.control.session_budget))
			throw Error("host_budget requires explicit aggregate dynamic session limits");
		demand = {cfg.control.session_budget, 0};
	} else if (!cfg.causality.job_id.empty())
		demand = {reservation(cfg.causality), 0};
	if (cfg.archive_and_forward.enabled)
		demand.write_bytes_per_second = cfg.archive_and_forward.history.write_bytes_per_second;
	return demand;
}

}  // namespace

void decode_fields(config::Fields& f, SpoolConfig& c) {
	f("dir", c.dir)("max_bytes", c.max_bytes)("recovery_bytes_per_second", c.recovery_bytes_per_second);
}

void decode_fields(config::Fields& f, Config& c) {
	decode_common(f, c.common);
	f("host_budget", c.host_budget)("plan_permits", c.plan_permits);
	f("node", c.node)("labels", c.labels)("proc_root", c.proc_root)("interval", c.interval)("spool", c.spool)(
	        "retry", c.retry)("sources", c.sources)("processors", c.processors)("exporter", c.exporter)(
	        "causality", c.causality)("control", c.control)("archive_and_forward", c.archive_and_forward);
}

void Config::validate() {
	if (node.empty()) {
		char host[256] = {};
		if (gethostname(host, sizeof host - 1) != 0 || host[0] == '\0') {
			throw Error("node is required");
		}
		node = host;
	}
	if (interval < 1s) {
		throw Error("interval must be at least 1s");
	}
	for (const auto& source : sources)
		etrace::agent::validate_source(source);
	if (!causality.job_id.empty() || causality.sdk_peer_pid || causality.linux_events ||
	    !causality.sdk_socket.empty() || !causality.trusted_stall_socket.empty() || causality.trusted_stall_pid ||
	    causality.storage_source_pid || causality.triggers() || causality.adaptive ||
	    !causality.startup_probes.empty() || !causality.allowed_probes.empty()) {
		causality.validate();
	}
	if (!causality.job_id.empty() || control.enabled()) {
		if (exporter.driver != "grpc" || node.size() > 256 || spool.max_bytes < (8 << 20))
			throw Error("facts require grpc, bounded node ID and at least 8 MiB spool");
		auto opts = exporter.options_as<etrace::agent::grpcexp::Options>();
		if (control.enabled()) {
			if (!opts.token.empty() &&
			    std::ranges::find(control.tokens, opts.token) != control.tokens.end())
				throw Error("control and fact transport must use separate tokens");
			if (!std::filesystem::path(spool.dir).is_absolute() ||
			    (!causality.kill_file.empty() &&
			     causality.kill_file != etrace::agent::freeze_path(spool.dir)))
				throw Error("control requires an absolute spool directory and a shared freeze file");
		}
		if (!opts.tls.enabled || opts.tls.insecure_skip_verify ||
		    (opts.token.empty() && opts.tls.cert_file.empty()))
			throw Error("facts require authenticated TLS");
		causality.batch_bytes(opts.max_send_msg_bytes);
		if (labels.contains("job_attempt"))
			throw Error("job_attempt is reserved for legacy fact conversion");
	}
	if (sources.empty() && !causality.linux_events && causality.sdk_socket.empty() &&
	    causality.trusted_stall_socket.empty()) {
		throw Error("at least one source is required");
	}
	if (exporter.driver.empty()) {
		throw Error("exporter.driver is required");
	}
	if (spool.recovery_bytes_per_second &&
	    (exporter.driver != "grpc" || spool.recovery_bytes_per_second > (1ULL << 32) ||
	     (host_budget.enabled() &&
	      spool.recovery_bytes_per_second >= host_budget.capacity.export_bytes_per_second)))
		throw Error("spool recovery requires grpc and spare export bandwidth");
	if (spool.dir.empty()) {
		throw Error("spool.dir is required");
	}
	control.validate();
	plan_permits.validate(causality.adaptive);
	if (plan_permits.enabled) {
		if (!host_budget.enabled() || (!control.enabled() && !causality.adaptive) ||
		    (causality.adaptive && !causality.target_pid) ||
		    (control.enabled() && (!control.multi_bindings || control.tenant != plan_permits.tenant ||
		                           control.cluster_uid != plan_permits.cluster_uid)) ||
		    plan_permits.directory == host_budget.directory || plan_permits.directory == spool.dir)
			throw Error("plan_permits require host budget and matching scoped adaptive sessions");
		if (archive_and_forward.enabled && archive_and_forward.history.write_bytes_per_second >
		                                           UINT64_MAX - host_budget.base.write_bytes_per_second)
			throw Error("plan_permits write reservation overflow");
	}
	if (archive_and_forward.enabled) {
		archive_and_forward.validate();
		if (control.enabled() || causality.job_id.empty() || !causality.target_pid ||
		    causality.target_pid > INT32_MAX ||
		    (!causality.sdk_socket.empty() && causality.sdk_peer_pid != causality.target_pid) ||
		    sources.size() > 1 ||
		    (!sources.empty() &&
		     sources.front().options_as<etrace::agent::offcpu::Options>().target_pid != causality.target_pid))
			throw Error(
			        "archive_and_forward requires a single resident job and matching PID-scoped sources");
		const auto remote = std::filesystem::weakly_canonical(spool.dir);
		const auto local = std::filesystem::weakly_canonical(archive_and_forward.history.state_dir);
		auto [a, b] = std::mismatch(remote.begin(), remote.end(), local.begin(), local.end());
		if (!std::filesystem::path(spool.dir).is_absolute() || a == remote.end() || b == local.end())
			throw Error("archive_and_forward requires separate absolute spool and history directories");
		const auto limit = std::min<uint64_t>(archive_and_forward.queue_bytes - 1024,
		                                      archive_and_forward.history.segment_bytes - 4096);
		if (causality.batch_bytes(exporter.options_as<etrace::agent::grpcexp::Options>().max_send_msg_bytes) +
		            causality.trigger_reserve() >
		    limit)
			throw Error("archive_and_forward queue or segment cannot hold a fact batch");
	}
	if (control.enabled() && !causality.job_id.empty() &&
	    !etrace::agent::policy::reservation(causality).exceeds(control.session_budget).empty())
		throw Error("resident causality exceeds control session budget");
	if (host_budget.enabled()) {
		host_budget.validate();
		if (exporter.driver != "grpc")
			throw Error("host_budget requires a metered grpc exporter");
		if (host_budget.directory == spool.dir ||
		    host_budget.directory == archive_and_forward.history.state_dir)
			throw Error("host budget requires a dedicated directory");
		host_budget.check(host_demand(*this));
		for (const auto& profile : host_profiles(*this))
			etrace::agent::offcpu::validate_map_budget(profile);
	}
}

void run(std::stop_token st, const Config& cfg) {
	auto log = log::make(cfg.common.log, "etrace-agent");
	std::optional<etrace::agent::policy::HostBudget> host;
	if (cfg.host_budget.enabled())
		host.emplace(cfg.host_budget, "remote/" + cfg.node + "/" + cfg.spool.dir, host_demand(cfg));
	telemetry::Registry reg;
	telemetry::Admin admin(cfg.common.admin, reg, log);
	spool::Spool queue(cfg.spool.dir, cfg.spool.max_bytes);

	etrace::agent::Deps deps{log, reg, cfg.proc_root};
	std::unique_ptr<capture::ForwardArchive> archive;
	if (cfg.archive_and_forward.enabled)
		archive = std::make_unique<capture::ForwardArchive>(cfg.archive_and_forward, cfg.causality, cfg.node,
		                                                    version, !cfg.sources.empty(), deps);
	etrace::agent::PipelineConfig pc;
	pc.mirror = archive.get();
	pc.resource = model::Resource{cfg.node, agent_id(cfg.node), version, cfg.labels};
	pc.interval = cfg.interval;
	std::vector<etrace::agent::offcpu::Source*> monitored;
	auto traffic = host ? std::make_shared<etrace::agent::policy::Traffic>() : nullptr;
	auto recovery =
	        cfg.spool.recovery_bytes_per_second
	                ? std::make_shared<etrace::agent::delivery::RecoveryBudget>(cfg.spool.recovery_bytes_per_second)
	                : nullptr;
	if (recovery) {
		reg.counter_func("etrace_agent_recovery_charged_bytes_total", "WAL replay bytes including retries",
		                 [recovery] { return static_cast<double>(recovery->charged_bytes()); });
		reg.gauge_func("etrace_agent_recovery_bytes_per_second", "Configured replay rate",
		               [rate = cfg.spool.recovery_bytes_per_second] { return static_cast<double>(rate); });
	}
	reg.gauge_func("etrace_agent_plan_permits_required", "External activation permits required",
	               [required = cfg.plan_permits.enabled] { return required ? 1.0 : 0.0; });
	auto transport_options = [&] {
		auto opts = cfg.exporter.options_as<etrace::agent::grpcexp::Options>();
		opts.traffic = traffic;
		opts.recovery = recovery;
		return opts;
	};
	if (host) {
		for (auto& profile : host_profiles(cfg)) {
			auto source = std::make_unique<etrace::agent::offcpu::Source>(std::move(profile), deps);
			monitored.push_back(source.get());
			pc.sources.push_back(std::move(source));
		}
	} else {
		for (const auto& sc : cfg.sources)
			pc.sources.push_back(etrace::agent::new_source(sc, deps));
	}
	for (const auto& p : cfg.processors) {
		pc.processors.add(etrace::agent::new_processor(p, deps));
	}
	if (host || recovery)
		pc.exporter = std::make_unique<etrace::agent::grpcexp::Exporter>(transport_options());
	else
		pc.exporter = etrace::agent::new_exporter(cfg.exporter, deps);
	pc.queue = &queue;
	pc.recovery = recovery;
	pc.retry = cfg.retry;
	pc.log = log;
	capture::PermitIssuer issuer{
	        cfg.plan_permits, cfg.node, cfg.proc_root, cfg.host_budget.directory,
	        cfg.host_budget.base.write_bytes_per_second +
	                (cfg.archive_and_forward.enabled ? cfg.archive_and_forward.history.write_bytes_per_second : 0)};
	std::unique_ptr<etrace::agent::FactRuntime> facts;
	if (!cfg.causality.job_id.empty()) {
		auto causal_cfg = cfg.causality;
		if (causal_cfg.kill_file.empty() && cfg.control.enabled()) {
			causal_cfg.kill_file = etrace::agent::freeze_path(cfg.spool.dir);
		}
		facts = std::make_unique<etrace::agent::FactRuntime>(
		        causal_cfg, std::make_unique<etrace::agent::grpcexp::Exporter>(transport_options()), cfg.node,
		        cfg.spool.dir, cfg.spool.max_bytes, cfg.retry, deps, archive.get(), std::function<bool()>{},
		        std::shared_ptr<etrace::agent::linux_source::ProbePool>{},
		        issuer.bind(causal_cfg, cfg.plan_permits.resident));

		admin.add_readiness_check("fact-spool", [&facts](Duration) {
			if (facts->saturated())
				throw Error("fact spool full");
		});
	}
	std::unique_ptr<etrace::agent::ControlServer> control_srv;
	if (cfg.control.enabled()) {
		auto transport = transport_options();
		const int transport_limit = transport.max_send_msg_bytes;
		auto factory = etrace::agent::ControlServer::make_runtime_factory(
		        std::move(transport), cfg.node, cfg.spool.dir, cfg.spool.max_bytes, cfg.retry, deps,
		        [issuer](const etrace::agent::SessionOptions& opts) {
			        return issuer.bind(
			                opts, {opts.binding_id, opts.attempt_id, opts.generation, opts.process_birth});
		        });
		auto control = cfg.control;
		control.activation.recovery_bytes_per_second = cfg.spool.recovery_bytes_per_second;
		const auto& scope = cfg.plan_permits;
		if (scope.enabled) {
			control.activation.permit_topology_version = scope.topology_version;
			control.activation.permit_scope_digest = sha256_hex(
			        nlohmann::json::array({scope.authority, scope.tenant, scope.site, scope.cluster_uid,
			                               scope.rack, scope.domains, scope.topology_version})
			                .dump());
		}
		control_srv = std::make_unique<etrace::agent::ControlServer>(
		        std::move(control), cfg.node, cfg.spool.dir,
		        [&queue, &facts] {
			        uint64_t total = static_cast<uint64_t>(std::max<int64_t>(0, queue.bytes()));
			        if (facts) {
				        total += facts->spool_bytes();
			        }
			        return total;
		        },
		        std::move(factory), log,
		        facts ? etrace::agent::policy::reservation(cfg.causality)
		              : etrace::agent::policy::SessionResources{},
		        transport_limit);
		admin.add_readiness_check("dynamic-sessions", [&control_srv](Duration) {
			if (!control_srv->ready())
				throw Error("dynamic session unavailable or spool saturated");
		});
	}
	if (facts || traffic)
		pc.observe = [&](auto& batch) {
			if (traffic)
				traffic->events.fetch_add(batch.events.size() + batch.offcpu.size());
			if (facts)
				facts->observe(batch);
		};
	etrace::agent::Pipeline pipe(std::move(pc), reg);

	auto max_bytes = cfg.spool.max_bytes;
	admin.add_readiness_check("spool", [&queue, max_bytes](Duration) {
		if (max_bytes > 0 && queue.bytes() >= max_bytes) {
			throw Error("spool full");
		}
	});

	if (host) {
		const auto state = host->observe({});
		if (state.limited)
			throw Error("host budget exhausted during startup");
		log.info("host budget reserved", {{"holders", state.holders}});
	}
	log.info("agent starting", {{"node", cfg.node}, {"version", version}});
	lifecycle::FuncComponent admin_c("admin", [&](std::stop_token s) { admin.run(s); });
	lifecycle::FuncComponent pipe_c("pipeline", [&](std::stop_token s) { pipe.run(s); });
	lifecycle::FuncComponent collect("fact-collect", [&](std::stop_token s) { facts->collect(s); });
	lifecycle::FuncComponent ship("fact-ship", [&](std::stop_token s) { facts->ship(s); });
	lifecycle::FuncComponent sdk("fact-sdk", [&](std::stop_token s) { facts->receive(s); });
	lifecycle::FuncComponent stalls("fact-coverage", [&](std::stop_token s) { facts->receive_stalls(s); });
	lifecycle::FuncComponent control("fact-control", [&](std::stop_token s) { facts->control(s); });
	lifecycle::FuncComponent control_http_c("control-http", [&](std::stop_token s) { control_srv->run(s); });
	std::atomic<bool> limited{false};
	lifecycle::FuncComponent monitor("host-budget", [&](std::stop_token token) {
		using namespace etrace::agent::policy;
		auto previous = process_counters(*traffic);
		HostPressure pressure;
		while (sleep_for(token, 1s)) {
			auto current = process_counters(*traffic);
			auto usage = host->observe(rates(previous, current));
			previous = current;
			const auto action = pressure.update(current.at, usage);
			if (action == HostAction::withdraw)
				throw Error("host budget withdrawn: " + std::string(usage.bottleneck));
			const bool reduce = action == HostAction::reduce;
			if (limited.exchange(reduce) == reduce)
				continue;
			for (auto* source : monitored)
				source->delivery_pressure(reduce);
			if (facts)
				facts->delivery_limit(std::max(1u, cfg.causality.events_per_second / (reduce ? 8 : 1)));
			log.warn("host budget pressure changed", {{"limited", reduce},
			                                          {"dimension", std::string(usage.bottleneck)},
			                                          {"utilization", usage.utilization}});
		}
	});
	std::vector<lifecycle::Component*> services{&admin_c, &pipe_c};
	if (host) {
		reg.gauge_func("etrace_agent_host_budget_limited", "", [&] { return limited.load() ? 1.0 : 0.0; });
		admin.add_readiness_check("host-budget", [&](Duration) {
			if (limited.load())
				throw Error("host budget under pressure");
		});
		services.push_back(&monitor);
	}
	if (control_srv) {
		services.push_back(&control_http_c);
	}
	if (facts) {
		services.push_back(&collect);
		services.push_back(&ship);
		if (!cfg.causality.sdk_socket.empty())
			services.push_back(&sdk);
		if (!cfg.causality.trusted_stall_socket.empty())
			services.push_back(&stalls);
		if (cfg.causality.adaptive)
			services.push_back(&control);
	}
	lifecycle::run(st, cfg.common.shutdown_timeout, services,
	               {[&] {
		                if (control_srv)
			                control_srv->close();
		                if (archive)
			                archive->close();
	                },
	                [&] {
		                if (facts)
			                facts->finish();
	                },
	                [&] { pipe.close(); }});
}

}  // namespace etrace::app::agent
