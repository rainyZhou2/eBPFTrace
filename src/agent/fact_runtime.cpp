#include "agent/fact_runtime.h"

#include <algorithm>
#include <ctime>
#include <filesystem>
#include <format>
#include <set>

#include "analysis/probe_plan.h"
#include "core/causality/ingest.h"
#include "platform/digest.h"
#include "platform/hex.h"
#include "platform/sync.h"

namespace etrace::agent {
namespace {
namespace v1 = causality::v1;
using Clock = std::chrono::steady_clock;

void wall_time(v1::ClockStamp* stamp, Time t, uint64_t uncertainty) {
	const auto ns = unix_nano(t);
	stamp->set_domain("unix");
	stamp->set_raw_ns(ns);
	stamp->set_normalized_ns(ns);
	stamp->set_uncertainty_ns(uncertainty);
	stamp->set_calibration_epoch(1);
}

bool included(const std::vector<std::string>& list, const std::string& name) {
	return std::ranges::find(list, name) != list.end();
}

v1::Event catalog(causality::CapabilitySet caps, const FactOptions& options) {
	v1::Event out;
	out.set_schema_version(1);
	out.set_provider(caps.provider);
	out.mutable_id()->set_source_instance("capabilities");
	wall_time(out.mutable_stamp(), now(), options.clock_error_ns);
	for (auto& c : caps.sources) {
		if (!options.adaptive || !included(options.allowed_probes, c.name()))
			c.set_configurable(false);
		*out.mutable_capabilities()->add_sources() = std::move(c);
	}
	return out;
}
}  // namespace

void decode_fields(config::Fields& f, FactOptions& o) {
	f("job_id", o.job_id)("sdk_socket", o.sdk_socket)("linux_events", o.linux_events)("target_pid", o.target_pid)(
	        "events_per_second", o.events_per_second)("clock_error_ns", o.clock_error_ns)("adaptive", o.adaptive)(
	        "allowed_probes", o.allowed_probes)("startup_probes", o.startup_probes)("kill_file", o.kill_file);
}

void FactOptions::validate() const {
	if (job_id.empty() || job_id.size() > 128 ||
	    job_id.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-") !=
	            std::string::npos)
		throw Error("causality.job_id must be a job attempt identifier");
	if (linux_events && (!target_pid || target_pid > INT32_MAX))
		throw Error("linux_events requires a positive target_pid");
	if (!events_per_second || events_per_second > 100000 || clock_error_ns > 60000000000ULL)
		throw Error("invalid causality clock or source budget");
	if (adaptive && (!linux_events || allowed_probes.empty() || !startup_probes.empty()))
		throw Error("adaptive probing needs linux_events, an allowlist and no static deep probes");
	if (!linux_events && !startup_probes.empty())
		throw Error("startup_probes require linux_events");
	if (!kill_file.empty() && !std::filesystem::path(kill_file).is_absolute())
		throw Error("kill_file must be absolute");
	for (const auto& probes : {allowed_probes, startup_probes}) {
		std::set<std::string> names;
		for (const auto& name : probes) {
			if (!names.insert(name).second ||
			    (name != "cgroup_quota" && name != "futex_sync" && name != "vm_reclaim" &&
			     name != "block_io" && name != "pthread_lock"))
				throw Error("invalid or repeated Linux probe");
		}
	}
}

FactRuntime::FactRuntime(FactOptions options, const grpcexp::Options& transport, std::string host,
                         const std::string& dir, int64_t max_bytes, const backoff::Policy& retry, Deps deps)
    : options_(std::move(options)),
      host_(std::move(host)),
      instance_(random_hex(16) + "-"),
      max_bytes_(max_bytes),
      retry_(retry),
      log_(deps.log),
      queue_(dir + "/facts-" + sha256_hex(options_.job_id).substr(0, 24), max_bytes),
      transport_(transport),
      pipeline_({.host_id = host_,
                 .job_id = options_.job_id,
                 .max_batch_bytes =
                         std::min(causality::kFactBatchBytes, static_cast<size_t>(transport.max_send_msg_bytes)),
                 .clock_error_ns = options_.clock_error_ns}),
      controller_({.max_events_per_second = options_.events_per_second}, 256),
      dropped_(deps.registry.counter("etrace_agent_fact_rejected_total")),
      retries_(deps.registry.counter("etrace_agent_fact_retries_total")),
      sent_(deps.registry.counter("etrace_agent_fact_batches_sent_total")),
      state_(deps.registry.gauge("etrace_agent_probe_state")) {
	sample_clock();
	if (!options_.sdk_socket.empty())
		socket_ = std::make_unique<SdkSocket>(options_.sdk_socket, host_, pipeline_, deps.registry);
	if (options_.linux_events) {
		source_ = std::make_unique<linux_source::Source>(options_.target_pid);
		auto status =
		        source_->start({host_, options_.job_id, deps.proc_root, options_.events_per_second}, *this);
		if (!status.ok())
			throw Error("linux events: " + status.message);
		if (!options_.startup_probes.empty()) {
			auto enabled =
			        source_->reconfigure({1, options_.startup_probes, options_.events_per_second, 300});
			if (!enabled.ok())
				throw Error("linux probes: " + enabled.message);
		}
		controller_.register_source("linux", source_.get());
	}
	deps.registry.gauge_func("etrace_agent_fact_history_events", "",
	                         [this] { return static_cast<double>(controller_.history().size()); });
	deps.registry.counter_func("etrace_agent_fact_gaps_total", "",
	                           [this] { return static_cast<double>(gaps_.load(std::memory_order_relaxed)); });
	deps.registry.gauge_func("etrace_agent_fact_spool_bytes", "",
	                         [this] { return static_cast<double>(queue_.bytes()); });
	deps.registry.counter_func("etrace_agent_fact_evicted_total", "",
	                           [this] { return static_cast<double>(queue_.evicted()); });
	deps.registry.counter_func("etrace_agent_fact_overflow_total", "",
	                           [this] { return static_cast<double>(pipeline_.dropped_count()); });
}

void FactRuntime::sample_clock() {
	const auto mono = std::chrono::duration_cast<Duration>(Clock::now().time_since_epoch()).count();
	pipeline_.add_clock_sample("monotonic", {static_cast<uint64_t>(mono), static_cast<uint64_t>(unix_nano(now()))});
}

causality::Status FactRuntime::emit(v1::Event e) {
	e.mutable_id()->set_source_instance(instance_ + e.id().source_instance());
	auto status = pipeline_.emit(std::move(e));
	if (!status.ok())
		dropped_.Increment();
	return status;
}

causality::Status FactRuntime::flush(std::stop_token stop) {
	return pipeline_.flush(stop);
}

void FactRuntime::observe(const model::Batch& batch) {
	for (const auto& event : batch.events) {
		if (options_.target_pid && event.task.pid != options_.target_pid)
			continue;
		v1::Event e;
		e.set_schema_version(1);
		e.set_provider("etrace.offcpu");
		e.mutable_id()->set_source_instance("offcpu");
		auto* actor = e.mutable_actor();
		actor->set_kind("thread");
		actor->set_opaque_id(std::format("{}:{}", event.task.pid, event.task.tid));
		actor->set_scope(host_);
		// The legacy record does not carry a thread birth time.
		actor->set_partial(true);
		if (event.trace.valid()) {
			e.set_trace_id(event.trace.trace_id.data(), event.trace.trace_id.size());
			e.set_span_id(event.trace.span_id.data(), event.trace.span_id.size());
		}
		wall_time(e.mutable_stamp(), event.start, options_.clock_error_ns);
		auto* interval = e.mutable_observation();
		wall_time(interval->mutable_end(), event.end, options_.clock_error_ns);
		switch (event.reason) {
			case model::OffCPUReason::blocked:
				interval->set_kind(v1::ObservedInterval::OFF_CPU_BLOCKED);
				break;
			case model::OffCPUReason::preempted:
				interval->set_kind(v1::ObservedInterval::OFF_CPU_PREEMPTED);
				break;
			case model::OffCPUReason::gpu:
				interval->set_kind(v1::ObservedInterval::GPU_HOST_WAIT);
				break;
			default:
				continue;
		}
		if (!emit(std::move(e)).ok()) {
			log_.warn("offcpu fact rejected");
			break;
		}
	}
}

void FactRuntime::report_loss(std::string reason, uint64_t count) {
	v1::Event e;
	e.set_schema_version(1);
	e.set_provider("etrace-agent");
	e.mutable_id()->set_source_instance("delivery");
	wall_time(e.mutable_stamp(), now(), options_.clock_error_ns);
	e.mutable_gap()->set_reason(std::move(reason));
	e.mutable_gap()->set_first_missing(1);
	e.mutable_gap()->set_last_missing(count);
	if (!emit(std::move(e)).ok())
		log_.warn("could not report fact loss");
}

void FactRuntime::heartbeat() {
	if (!source_)
		return;
	auto caps = catalog(source_->capabilities(), options_);
	if (!emit(std::move(caps)).ok())
		log_.warn("capability snapshot dropped");
}

void FactRuntime::persist() {
	auto before = queue_.evicted();
	bool has_data = false;
	for (auto& batch : pipeline_.drain_batches(unix_nano(now()))) {
		has_data |= std::ranges::any_of(batch.events(), [](const auto& event) { return !event.has_gap(); });
		std::string bytes;
		if (!batch.SerializeToString(&bytes))
			throw Error("cannot encode fact batch");
		queue_.put(bytes);
		for (const auto& event : batch.events()) {
			if (event.has_gap())
				gaps_.fetch_add(1, std::memory_order_relaxed);
			if (options_.adaptive && !event.has_capabilities() && event.provider() == "etrace-linux")
				controller_.record_baseline_event(event);
		}
	}
	if (auto lost = queue_.evicted() - before; lost > 0) {
		log_.warn("fact spool evicted batches", {{"count", lost}});
		if (has_data)
			report_loss("fact_spool_eviction", lost);
	}
}

bool FactRuntime::saturated() const {
	return queue_.bytes() >= max_bytes_;
}

void FactRuntime::collect(std::stop_token stop) {
	auto next = Clock::now();
	heartbeat();
	do {
		if (Clock::now() >= next + 5s) {
			next = Clock::now();
			sample_clock();
			heartbeat();
		}
		persist();
	} while (sleep_for(stop, 250ms));
}

void FactRuntime::receive(std::stop_token stop) {
	socket_->run(stop);
}

void FactRuntime::finish() {
	if (source_)
		source_->stop();
	auto status = flush({});
	if (!status.ok())
		throw Error(status.message);
	persist();
}

void FactRuntime::ship(std::stop_token stop) {
	int attempt = 0;
	while (!stop.stop_requested()) {
		auto record = queue_.peek();
		if (!record) {
			sleep_for(stop, 100ms);
			continue;
		}
		v1::FactBatch batch;
		try {
			if (!batch.ParseFromString(record->data) || batch.events().empty())
				throw PermanentError("invalid queued fact batch");
			transport_.export_facts(stop, batch);
			sent_.Increment();
		} catch (const PermanentError& e) {
			log_.error("rejected fact batch", {{"err", e}, {"record", record->id}});
			dropped_.Increment();
			if (std::ranges::any_of(batch.events(), [](const auto& e) { return !e.has_gap(); }))
				report_loss("rejected_fact_batch", 1);
		} catch (const std::exception& e) {
			if (stop.stop_requested())
				return;
			retries_.Increment();
			log_.warn("retrying fact delivery", {{"err", e}, {"attempt", attempt}});
			if (!retry_.wait(stop, attempt))
				return;
			attempt = std::min(30, attempt + 1);
			continue;
		}
		queue_.ack(record->id);
		attempt = 0;
	}
}

void FactRuntime::control(std::stop_token stop) {
	v1::PlanRequest req;
	req.set_host_id(host_);
	req.set_job_id(options_.job_id);
	std::string last;
	auto next = Clock::now();
	auto last_cpu = std::clock();
	auto last_tick = next;
	auto losses = [this] { return pipeline_.dropped_count() + gaps_.load(std::memory_order_relaxed); };
	auto drops = losses();
	policy::CaiTelemetry health;
	do {
		const auto t = Clock::now();
		std::error_code ec;
		health.kill_switch =
		        !options_.kill_file.empty() && (std::filesystem::exists(options_.kill_file, ec) || ec);
		health.queue_saturation = static_cast<double>(queue_.bytes()) / max_bytes_;
		if (t - last_tick >= 1s) {
			auto current = std::clock();
			health.cpu_ratio = static_cast<double>(current - last_cpu) / CLOCKS_PER_SEC /
			                   std::chrono::duration<double>(t - last_tick).count();
			last_cpu = current;
			last_tick = t;
			auto observed = losses();
			health.conflict_detected = drops != observed;
			drops = observed;
		}
		auto action = controller_.step(t, health);
		if (action.probes_changed)
			log_.info("restored baseline probes", {{"state", policy::to_string(action.state)}});
		state_.Set(static_cast<int>(controller_.state()));
		if (t < next || !health.healthy())
			continue;
		next = t + 2s;
		v1::PlanAssignment assigned;
		try {
			assigned = transport_.poll_plan(stop, req);
		} catch (const std::exception& e) {
			if (stop.stop_requested())
				break;
			log_.warn("probe control unavailable", {{"err", e}});
			controller_.kill(Clock::now());
			continue;
		}
		if (stop.stop_requested())
			break;
		if (!assigned.has_plan() || assigned.expires_ns() <= unix_nano(now())) {
			if (controller_.state() == policy::CaiState::targeted)
				controller_.kill(Clock::now());
			continue;
		}
		if (controller_.state() == policy::CaiState::targeted && assigned.diagnosis_id() != last)
			controller_.kill(Clock::now());
		if (controller_.state() != policy::CaiState::baseline || assigned.diagnosis_id() == last)
			continue;
		const auto& plan = assigned.plan();
		if (plan.host() != host_ || plan.provider() != "etrace-linux" || plan.sources_size() > 8)
			continue;
		auto capabilities = catalog(source_->capabilities(), options_);
		auto remaining = (assigned.expires_ns() - unix_nano(now())) / 1000000000;
		if (remaining <= 0 || remaining > 300)
			continue;
		// Recompute closure and cost from the local catalog, never apply a remote probe list verbatim.
		std::set<std::string> gaps(plan.covered_gaps().begin(), plan.covered_gaps().end());
		auto allowed = causality::plan_probes(capabilities, gaps, options_.events_per_second, 8,
		                                      static_cast<uint32_t>(remaining));
		if (allowed.sources().empty())
			continue;
		try {
			action = controller_.apply_plan(Clock::now(), allowed, health);
		} catch (const Error& e) {
			log_.warn("targeted probes unavailable", {{"err", e}, {"diagnosis", assigned.diagnosis_id()}});
			controller_.kill(Clock::now());
			report_loss("probe_reconfiguration_failed", 1);
			continue;
		}
		if (action.probes_changed) {
			last = assigned.diagnosis_id();
			log_.info("targeted probes enabled", {{"diagnosis", last},
			                                      {"history_events", controller_.history().size()},
			                                      {"ttl_seconds", remaining},
			                                      {"sources", allowed.sources_size()}});
		}
	} while (sleep_for(stop, 200ms));
	controller_.kill(Clock::now());
}

}  // namespace etrace::agent
