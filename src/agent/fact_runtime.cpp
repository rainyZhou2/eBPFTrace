#include "agent/fact_runtime.h"

#include <sys/resource.h>
#include <unistd.h>
#include <algorithm>
#include <cmath>
#include <ctime>
#include <exception>
#include <format>
#include <fstream>
#include <map>
#include <thread>

#include "agent/delivery/dispatch.h"
#include "agent/freeze_file.h"
#include "agent/policy/cluster_profile.h"
#include "agent/source/linux/catalog.h"
#include "agent/source/process_scope.h"
#include "analysis/probe_plan.h"
#include "core/causality/ingest.h"
#include "model/offcpu_evidence.h"
#include "platform/digest.h"
#include "platform/hex.h"
#include "platform/sync.h"
#include "wire/offcpu_kind.h"

namespace etrace::agent {
namespace {
namespace v1 = causality::v1;
using Clock = std::chrono::steady_clock;

class GuardedSink final : public causality::IEventSink {
public:
	GuardedSink(causality::IEventSink& sink, std::function<bool()> admitted)
	    : sink_(sink), admitted_(std::move(admitted)) {}
	causality::Status emit(v1::Event event) override {
		if (!admitted_())
			return causality::Status::Unavailable("binding expired");
		return sink_.emit(std::move(event));
	}
	causality::Status flush(std::stop_token stop) override { return sink_.flush(stop); }

private:
	causality::IEventSink& sink_;
	std::function<bool()> admitted_;
};

std::optional<uint64_t> thread_user_ns() {
	rusage usage{};
	if (::getrusage(RUSAGE_THREAD, &usage) || usage.ru_utime.tv_sec < 0 || usage.ru_utime.tv_usec < 0)
		return {};
	return static_cast<uint64_t>(usage.ru_utime.tv_sec) * 1000000000 + usage.ru_utime.tv_usec * 1000;
}

void wall_time(v1::ClockStamp* stamp, Time t, uint64_t uncertainty) {
	const auto ns = unix_nano(t);
	stamp->set_domain("unix");
	stamp->set_raw_ns(ns);
	stamp->set_normalized_ns(ns);
	stamp->set_uncertainty_ns(uncertainty);
	stamp->set_calibration_epoch(1);
}

bool included(const std::vector<std::string>& list, const std::string& name) {
	if (std::ranges::find(list, name) != list.end())
		return true;
	return std::ranges::find(list, linux_source::sync_alias) != list.end() &&
	       std::ranges::any_of(linux_source::sync_groups, [&](auto id) { return linux_source::names[id] == name; });
}

v1::Event catalog(causality::CapabilitySet caps, const FactOptions& options) {
	v1::Event out;
	out.set_schema_version(1);
	out.set_provider(caps.provider);
	out.mutable_id()->set_source_instance("capabilities");
	wall_time(out.mutable_stamp(), now(), options.clock_error_ns);
	if (options.probe_profile)
		*out.mutable_capabilities()->mutable_profile() = *options.probe_profile;
	for (auto& c : caps.sources) {
		c.set_authorized(c.active() || (options.adaptive && included(options.allowed_probes, c.name())));
		if (!c.authorized())
			c.set_configurable(false);
		*out.mutable_capabilities()->add_sources() = std::move(c);
	}
	return out;
}
}  // namespace

FactRuntime::FactRuntime(FactOptions options, std::unique_ptr<delivery::Facts> transport, std::string host,
                         const std::string& dir, int64_t max_bytes, const backoff::Policy& retry, Deps deps,
                         delivery::Mirror* mirror, std::function<bool()> admission,
                         std::shared_ptr<linux_source::ProbePool> probe_pool,
                         std::unique_ptr<policy::ActivationPermit> permit)
    : options_(std::move(options)),
      host_(std::move(host)),
      proc_root_(deps.proc_root),
      instance_(random_hex(16) + "-"),
      max_bytes_(max_bytes),
      retry_(retry),
      log_(deps.log),
      queue_(dir + "/facts-" + sha256_hex(options_.job_id).substr(0, 24), max_bytes),
      outcomes_(dir + "/outcomes-" + sha256_hex(options_.job_id + "\n" + host_).substr(0, 24),
                std::min<int64_t>(max_bytes, 4 << 20)),
      transport_(std::move(transport)),
      mirror_(mirror),
      permit_(std::move(permit)),
      admitted_(admission),
      pipeline_({.host_id = host_,
                 .job_id = options_.job_id,
                 .max_batch_events = options_.batch.max_events,
                 .max_batch_bytes = options_.batch_bytes(transport_ ? transport_->payload_limit() : 0),
                 .clock_error_ns = options_.clock_error_ns}),
      controller_(
              {.max_events_per_second = options_.events_per_second,
               .max_active_sources = options_.max_active_sources,
               .cooldown = std::min<Duration>(
                       300s, options_.probe_cooldown + policy::host_probe_jitter(host_, options_.max_probe_jitter))},
              options_.history_capacity),
      capture_(options_.trigger_wait_ns, options_.trigger_p99_ns, options_.auto_followups, options_.slo,
               options_.probe_profile ? options_.probe_profile->workload() : ""),
      synced_(deps.registry.gauge("etrace_agent_clock_synced")),
      clock_error_(deps.registry.gauge("etrace_agent_clock_error_ns")),
      apply_latency_(prometheus::BuildHistogram()
                             .Name("etrace_plan_apply_seconds")
                             .Help("Local activation duration by cluster tier and outcome")
                             .Register(deps.registry.prom())),
      persisted_(deps.registry.counter("etrace_agent_facts_persisted_total")),
      dropped_(deps.registry.counter("etrace_agent_fact_rejected_total")),
      retries_(deps.registry.counter("etrace_agent_fact_retries_total")),
      sent_(deps.registry.counter("etrace_agent_fact_batches_sent_total")),
      archived_(deps.registry.counter("etrace_agent_fact_batches_archived_total")),
      state_(deps.registry.gauge("etrace_agent_probe_state")),
      bpf_known_(deps.registry.gauge("etrace_agent_bpf_runtime_known")),
      queue_limited_(deps.registry.gauge("etrace_agent_probe_queue_limited")) {
	telemetry_.set_bpf_cpu_ratio(-1);
	sample_clock();
	if (admission) {
		sdk_gate_ = std::make_unique<GuardedSink>(pipeline_, admission);
		linux_gate_ =
		        std::make_unique<GuardedSink>(static_cast<causality::IEventSink&>(*this), std::move(admission));
	}
	if (!options_.trusted_stall_socket.empty())
		coverage_ = std::make_unique<SdkSocket>(options_.trusted_stall_socket, host_, pipeline_, deps.registry,
		                                        options_.trusted_stall_pid);
	if (!options_.sdk_socket.empty())
		socket_ = std::make_unique<SdkSocket>(options_.sdk_socket, host_, sdk_gate_ ? *sdk_gate_ : pipeline_,
		                                      deps.registry, 0, options_.storage_source_pid,
		                                      options_.sdk_peer_pid, options_.job_id);
	if (options_.linux_events) {
		source_ = std::make_unique<linux_source::Source>(
		        options_.target_pid,
		        transport_->destination() == delivery::Destination::history ? options_.max_map_bytes : 0,
		        std::move(probe_pool));
		auto status = source_->start({host_, options_.job_id, deps.proc_root, options_.events_per_second},
		                             linux_gate_ ? *linux_gate_ : *this);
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
	deps.registry.gauge_func("etrace_agent_pending_outcomes", "",
	                         [this] { return static_cast<double>(outcomes_.size()); });
	deps.registry.counter_func("etrace_agent_lost_outcomes_total", "",
	                           [this] { return static_cast<double>(outcomes_.evicted() + outcomes_.corrupted()); });
	if (queue_.evicted())
		report_loss("spool_restart_eviction", queue_.evicted());
	deps.registry.counter_func("etrace_agent_fact_corrupt_total", "",
	                           [this] { return static_cast<double>(queue_.corrupted()); });
	deps.registry.gauge_func("etrace_agent_fact_history_events", "",
	                         [this] { return static_cast<double>(controller_.history().size()); });
	deps.registry.counter_func(
	        "etrace_agent_fact_payload_bytes_total", "Acknowledged fact payload bytes before transport framing",
	        [this] { return static_cast<double>(exported_bytes_.load(std::memory_order_relaxed)); });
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
	auto sync = read_sync(options_.clock_mode, options_.clock_file, unix_nano(now()));
	auto start = Clock::now();
	const auto wall = unix_nano(now());
	auto width = std::chrono::duration_cast<Duration>(Clock::now() - start);
	const auto mono = std::chrono::duration_cast<Duration>(start.time_since_epoch()) + width / 2;
	sync.error_ns += width.count() / 2;
	pipeline_.set_sync(options_.clock_mode == "configured" ? TimeSync{} : sync,
	                   causality::ClockSample{static_cast<uint64_t>(mono.count()), static_cast<uint64_t>(wall)});
	const auto epoch = pipeline_.epoch();
	synced_.Set(options_.clock_mode == "configured" ? -1 : (sync.synced ? 1 : 0));
	clock_error_.Set(static_cast<double>(options_.clock_error_ns + sync.error_ns));
	std::lock_guard lock(telemetry_mutex_);
	telemetry_.set_clock_source(sync.source);
	telemetry_.set_clock_synced(sync.synced);
	telemetry_.set_calibration_epoch(epoch);
	telemetry_.set_clock_offset_ns(sync.offset_ns);
	telemetry_.set_clock_error_ns(options_.clock_error_ns + sync.error_ns);
}

causality::Status FactRuntime::emit(v1::Event e) {
	if (e.provider() == "etrace-linux" && !e.has_capabilities()) {
		e.set_probe_source(e.id().source_instance());
		accounting_.bind(e);
	}
	e.mutable_id()->set_source_instance(instance_ + e.id().source_instance());
	const auto capture = e.capture_ref();
	const auto source = capture.empty() ? std::string{} : e.probe_source();
	std::optional<uint64_t> begin;
	if (!capture.empty())
		begin = thread_user_ns();
	auto status = pipeline_.emit(std::move(e));
	if (!capture.empty()) {
		const auto finish = thread_user_ns();
		std::optional<uint64_t> consumed;
		if (begin && finish && *finish >= *begin)
			consumed = *finish - *begin;
		accounting_.record_cpu(capture, source, consumed);
	}
	if (!status.ok()) {
		if (!capture.empty())
			accounting_.reject(capture, source);
		dropped_.Increment();
	}
	return status;
}

causality::Status FactRuntime::flush(std::stop_token stop) {
	return pipeline_.flush(stop);
}

void FactRuntime::observe(model::Batch& batch) {
	HostScopes scopes(proc_root_);
	const auto tick = 1000000000ULL / std::max(1L, sysconf(_SC_CLK_TCK));
	if (batch.gpu_identity_gaps)
		report_loss("gpu_identity_incomplete", batch.gpu_identity_gaps);
	for (size_t i = 0; i < batch.events.size(); ++i) {
		auto& event = batch.events[i];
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
		e.set_host_id(host_);
		actor->set_generation(event.thread_birth_ns / tick * tick);
		if (!scopes.bind(e))
			actor->set_partial(true);
		if (event.trace.valid()) {
			e.set_trace_id(event.trace.trace_id.data(), event.trace.trace_id.size());
			e.set_span_id(event.trace.span_id.data(), event.trace.span_id.size());
		}
		wall_time(e.mutable_stamp(), event.start, options_.clock_error_ns);
		auto* interval = e.mutable_observation();
		wall_time(interval->mutable_end(), event.end, options_.clock_error_ns);
		const auto kind = wire::offcpu_kind(event.reason);
		if (!kind)
			continue;
		interval->set_kind(*kind);
		batch.evidence_job = options_.job_id;
		event.evidence_id = model::offcpu_evidence_id(batch, batch.evidence_job, i);
		interval->set_evidence_ref(event.evidence_id);
		if (!emit(std::move(e)).ok()) {
			uint64_t untried = 0;
			int64_t min_start = unix_nano(event.start);
			int64_t max_end = std::max(min_start + 1, unix_nano(event.end));
			for (size_t j = i; j < batch.events.size(); ++j) {
				const auto& rem = batch.events[j];
				if ((options_.target_pid && rem.task.pid != options_.target_pid) ||
				    !wire::offcpu_kind(rem.reason))
					continue;
				++untried;
				min_start = std::min(min_start, unix_nano(rem.start));
				max_end = std::max(max_end, unix_nano(rem.end));
			}
			pipeline_.record_tail_unclosed("offcpu", "observe_emit_rejected", untried,
			                               {min_start, std::max(min_start + 1, max_end)});
			log_.warn("offcpu fact rejected");
			break;
		}
	}
}

void FactRuntime::report_loss(std::string reason, uint64_t count) {
	v1::CoverageGap gap;
	gap.set_reason(std::move(reason));
	gap.set_first_missing(1);
	gap.set_last_missing(count);
	submit_gap(std::move(gap));
}
void FactRuntime::report_batch_loss(const v1::FactBatch& batch, const std::string& reason) {
	accounting_.record(batch, policy::Delivery::lost);
	auto ranges = delivery_gaps(batch, reason);
	for (auto& gap : ranges)
		submit_gap(std::move(gap));
}
void FactRuntime::submit_gap(v1::CoverageGap gap) {
	v1::Event e;
	e.set_schema_version(1);
	e.set_provider("etrace-agent");
	e.mutable_id()->set_source_instance("delivery");
	wall_time(e.mutable_stamp(), now(), options_.clock_error_ns);
	*e.mutable_gap() = std::move(gap);
	if (!emit(std::move(e)).ok())
		log_.warn("could not report fact loss");
}

void FactRuntime::heartbeat() {
	causality::CapabilitySet snapshot;
	if (source_)
		snapshot = source_->capabilities();
	else
		snapshot.provider = "etrace-agent";
	auto caps = catalog(std::move(snapshot), options_);
	auto* stats = caps.mutable_capabilities()->mutable_telemetry();
	{
		std::lock_guard lock(telemetry_mutex_);
		*stats = telemetry_;
		if (options_.probe_profile)
			causality::apply_probe_feedback(*caps.mutable_capabilities()->mutable_profile(), feedback_,
			                                host_);
	}
	for (const auto& probe : caps.capabilities().sources())
		if (probe.active())
			stats->add_active_probes(probe.name());
	stats->set_history_events(static_cast<uint32_t>(controller_.history().size()));
	stats->set_total_gaps(gaps_.load());
	stats->set_spool_bytes(spool_bytes());
	stats->set_lost_records(queue_.corrupted() + queue_.evicted() + pipeline_.dropped_count());
	if (!options_.adaptive)
		stats->set_policy_state("STATIC");
	if (!emit(std::move(caps)).ok())
		log_.warn("capability snapshot dropped");
}

void FactRuntime::persist() {
	bool failed = false, attempted = false;
	for (auto& batch : pipeline_.drain_batches(unix_nano(now()))) {
		attempted = true;
		auto intent = options_.adaptive && capture_allowed_.load()
		                      ? capture_.prepare(batch, controller_.history(), unix_nano(now()))
		                      : std::nullopt;
		event_count_.fetch_add(batch.events_size(), std::memory_order_relaxed);
		auto before = queue_.evicted();
		std::vector<spool::Record> losses;
		try {
			pipeline_.update_persisted_counts(batch);
			const auto bytes = batch.SerializeAsString();
			if (mirror_)
				mirror_->offer(delivery::Payload::facts, batch.batch_id(), bytes);
			queue_.put(bytes, &losses);
			if (intent)
				capture_.commit(*intent);
			accounting_.record(batch, policy::Delivery::persisted);
			pipeline_.persisted(batch);
			persisted_.Increment(batch.events_size());
			for (auto& event : batch.events()) {
				if (event.has_gap())
					++gaps_;
				if (options_.adaptive && !event.has_capabilities() && !event.has_gap() &&
				    event.provider() == "etrace-linux")
					controller_.record_baseline_event(event);
			}
		} catch (const Error& e) {
			failed = true;
			++failed_writes_;
			dropped_.Increment(batch.events_size());
			log_.error("fact persistence failed", {{"err", e}, {"batch", batch.batch_id()}});
			report_batch_loss(batch, "fact_persistence_uncertain");
		}
		auto count = queue_.evicted() - before;
		for (auto& record : losses) {
			v1::FactBatch lost;
			if (lost.ParseFromString(record.data)) {
				report_batch_loss(lost, "fact_spool_eviction");
				if (count)
					--count;
			}
		}
		if (count)
			report_loss("fact_spool_eviction_unknown_range", count);
	}
	if (attempted)
		write_error_ = failed;
}

uint64_t FactRuntime::spool_bytes() const noexcept {
	return static_cast<uint64_t>(std::max<int64_t>(0, queue_.bytes())) +
	       static_cast<uint64_t>(std::max<int64_t>(0, outcomes_.bytes()));
}

void FactRuntime::delivery_limit(uint32_t events_per_second) {
	if (source_)
		source_->delivery_limit(events_per_second);
}

linux_source::Usage FactRuntime::linux_usage() const {
	return source_ ? source_->usage() : linux_source::Usage{};
}

bool FactRuntime::source_healthy() const {
	return !source_ || source_->healthy();
}

bool FactRuntime::saturated() const {
	return write_error_.load() || queue_.bytes() >= max_bytes_ ||
	       outcomes_.bytes() >= std::min<int64_t>(max_bytes_, 4 << 20);
}

FactRuntime::SnapshotProgress FactRuntime::snapshot_barrier(std::stop_token stop, Clock::time_point deadline) {
	if (transport_->destination() != delivery::Destination::history)
		throw Error("snapshot barrier requires local FIFO delivery");
	if (stop.stop_requested() || Clock::now() >= deadline)
		return {};
	std::unique_lock lock(barrier_.mutex);
	if (!barrier_.changed.wait_until(lock, stop, deadline, [&] { return !barrier_.waiting; }))
		return {};
	auto lost_facts = [&] { return queue_.evicted() + queue_.corrupted() + pipeline_.dropped_count(); };
	auto lost_outcomes = [&] { return outcomes_.evicted() + outcomes_.corrupted(); };
	const auto facts_before = lost_facts(), outcomes_before = lost_outcomes();
	const auto generation = ++barrier_.requested;
	if (!flush(stop).ok())
		return {};
	barrier_.waiting = true;
	barrier_.changed.wait_until(lock, stop, deadline, [&] {
		return barrier_.outcomes >= generation || lost_facts() != facts_before ||
		       lost_outcomes() != outcomes_before;
	});
	barrier_.waiting = false;
	barrier_.changed.notify_all();
	const bool fact_loss = lost_facts() != facts_before || write_error_.load();
	const bool outcome_loss = lost_outcomes() != outcomes_before;
	return {barrier_.facts >= generation && !fact_loss, barrier_.outcomes >= generation && !outcome_loss, fact_loss,
	        outcome_loss};
}

void FactRuntime::advance_snapshot() {
	const auto generation = barrier_.persisted.load();
	if (!generation || (generation == barrier_.shipping && barrier_.completed))
		return;
	if (generation != barrier_.shipping) {
		barrier_.shipping = generation;
		barrier_.pending_facts = queue_.size();
		barrier_.awaiting_outcomes = true;
		barrier_.completed = false;
	}
	if (barrier_.pending_facts)
		return;
	if (barrier_.awaiting_outcomes) {
		{
			std::lock_guard lock(barrier_.mutex);
			barrier_.facts = generation;
		}
		// ProbeAccounting bounds unsettled plans at 64. Include corrections unlocked by this fact prefix.
		for (size_t n = 0; n < 64; ++n)
			if (!deliver_correction())
				break;
		barrier_.pending_outcomes = outcomes_.size();
		barrier_.awaiting_outcomes = false;
	}
	if (!barrier_.pending_outcomes) {
		barrier_.completed = true;
		std::lock_guard lock(barrier_.mutex);
		if (barrier_.outcomes < generation) {
			barrier_.outcomes = generation;
			barrier_.changed.notify_all();
		}
	}
}

void FactRuntime::collect(std::stop_token stop) {
	auto next = Clock::now();
	heartbeat();
	do {
		const bool periodic = Clock::now() >= next + causality::kCapabilityInterval;
		if (periodic) {
			next = Clock::now();
			sample_clock();
		}
		if (policy_changed_.exchange(false) || periodic)
			heartbeat();
		const auto requested = barrier_.requested.load();
		const bool snapshot = requested != barrier_.persisted.load();
		if (snapshot && !flush(stop).ok())
			break;
		persist();
		if (snapshot && !write_error_.load())
			barrier_.persisted = requested;
		pipeline_.wait_for_batch(stop, options_.batch.max_delay);
	} while (!stop.stop_requested());
}

void FactRuntime::receive_stalls(std::stop_token stop) {
	coverage_->run(stop);
}
void FactRuntime::receive(std::stop_token stop) {
	socket_->run(stop, options_.sdk_receive_batch);
}

void FactRuntime::finish() {
	if (source_)
		source_->stop();
	auto status = flush({});
	if (!status.ok())
		throw Error(status.message);
	persist();
}

void FactRuntime::deliver_outcome(std::stop_token stop) {
	auto record = outcomes_.peek();
	if (!record)
		return;
	v1::PlanOutcome receipt;
	if (!receipt.ParseFromString(record->data) || receipt.host() != host_ || receipt.job_id() != options_.job_id ||
	    receipt.observed_ns() < unix_nano(now() - 24h)) {
		outcomes_.quarantine(record->id);
		log_.warn("expired or corrupt plan outcome", {{"record", record->id}});
		return;
	}
	try {
		transport_->report_outcome(stop, receipt);
		outcomes_.ack(record->id);
		if (barrier_.pending_outcomes)
			--barrier_.pending_outcomes;
	} catch (const PermanentError& e) {
		outcomes_.quarantine(record->id);
		log_.error("rejected plan outcome", {{"err", e}, {"plan_id", receipt.plan_id()}});
	}
}

uint64_t FactRuntime::losses() const {
	return gaps_.load() + delivery_losses();
}

uint64_t FactRuntime::delivery_losses() const {
	return pipeline_.dropped_count() + queue_.evicted() + queue_.corrupted() + outcomes_.evicted() +
	       outcomes_.corrupted() + failed_writes_.load();
}

v1::CaptureTelemetry FactRuntime::telemetry() {
	std::lock_guard lock(telemetry_mutex_);
	return telemetry_;
}

void FactRuntime::publish_capabilities(std::stop_token stop) {
	if (!socket_ && !coverage_)
		return;
	v1::ContractCapabilities caps;
	try {
		caps = transport_->capabilities(stop);
	} catch (const std::exception& e) {
		log_.warn("capability discovery failed", {{"err", e}});
	}
	if (socket_)
		socket_->advertise(caps);
	if (coverage_)
		coverage_->advertise(caps);
}

void FactRuntime::persist_outcome(const v1::PlanOutcome& outcome) {
	const auto bytes = outcome.SerializeAsString();
	if (mirror_)
		mirror_->offer(delivery::Payload::outcome, outcome.plan_id(), bytes);
	outcomes_.put(bytes);
}

bool FactRuntime::deliver_correction() {
	if (auto correction = accounting_.correction()) {
		persist_outcome(*correction);
		accounting_.ack_correction(correction->plan_id());
		return true;
	}
	return false;
}

bool FactRuntime::deliver_facts(std::stop_token stop, delivery::Dispatch& dispatch) {
	auto record = dispatch.next(queue_);
	if (!record)
		return false;
	v1::FactBatch batch;
	if (!batch.ParseFromString(record->data) || batch.events().empty()) {
		queue_.quarantine(record->id);
		dropped_.Increment();
		return true;
	}
	try {
		transport_->export_facts(stop, batch);
		if (transport_->destination() == delivery::Destination::history) {
			accounting_.record(batch, policy::Delivery::archived);
			archived_.Increment();
		} else {
			accounting_.record(batch, policy::Delivery::exported);
			sent_.Increment();
		}
		if (transport_->destination() == delivery::Destination::collector)
			exported_bytes_.fetch_add(record->data.size(), std::memory_order_relaxed);
	} catch (const PermanentError& e) {
		log_.error("rejected fact batch", {{"err", e}, {"record", record->id}});
		dropped_.Increment(batch.events_size());
		report_batch_loss(batch, "rejected_fact_batch");
		if (transport_->destination() == delivery::Destination::history) {
			queue_.quarantine(record->id);
			return true;
		}
	}
	queue_.ack(record->id);
	if (barrier_.pending_facts)
		--barrier_.pending_facts;

	return true;
}

void FactRuntime::drain(std::stop_token stop) {
	delivery::Dispatch dispatch(transport_->recovery_budget());
	int attempt = 0;
	while (!stop.stop_requested()) {
		try {
			deliver_correction();
			if (outcomes_.size())
				deliver_outcome(stop);
			if (!deliver_facts(stop, dispatch) && outcomes_.size() == 0) {
				if (!queue_.size())
					return;
				if (++attempt > 24 || !sleep_for(stop, 100ms))
					break;
				continue;
			}
			attempt = 0;
		} catch (const Error& e) {
			if (++attempt > 24)
				throw;
			retries_.Increment();
			log_.warn("final delivery delayed", {{"err", e}});
			if (!retry_.wait(stop, attempt - 1))
				break;
		}
	}
	if (spool_bytes())
		throw Error("fact delivery deadline exceeded, retaining WAL");
}

void FactRuntime::ship(std::stop_token stop) {
	auto* recovery = transport_->recovery_budget();
	delivery::Dispatch dispatch(recovery);
	auto audit_retry = Clock::time_point::min();
	int audit_attempt = 0;
	auto refresh = Clock::time_point::min();
	auto updates = [&](std::stop_token stop) {
		if ((socket_ || coverage_) && Clock::now() >= refresh) {
			refresh = Clock::now() + 30s;
			try {
				publish_capabilities(stop);
			} catch (const std::exception& e) {
				log_.warn("SDK capability publication failed", {{"err", e}});
			}
		}
		if (Clock::now() >= audit_retry) {
			try {
				deliver_correction();
				if (outcomes_.size())
					deliver_outcome(stop);
				audit_attempt = 0;
			} catch (const std::exception& e) {
				if (stop.stop_requested())
					return;
				log_.warn("retrying plan outcome", {{"err", e}});
				audit_retry = Clock::now() + retry_.delay(audit_attempt);
				audit_attempt = std::min(30, audit_attempt + 1);
			}
		}
	};

	// A stalled recovery RPC must not hold the outcome WAL. Local snapshots
	// instead use the same FIFO owner for the two prefixes.
	std::stop_source cancellation;
	std::stop_callback cancel(stop, [&] { cancellation.request_stop(); });
	const auto token = cancellation.get_token();
	std::exception_ptr failure;
	std::jthread receipts;
	if (recovery && transport_->destination() == delivery::Destination::collector) {
		receipts = std::jthread([&](std::stop_token lifetime) {
			std::stop_callback shutdown(lifetime, [&] { cancellation.request_stop(); });
			try {
				while (!token.stop_requested()) {
					updates(token);
					if (!sleep_for(token,
					               outcomes_.size() && Clock::now() >= audit_retry ? 1ms : 100ms))
						break;
				}
			} catch (...) {
				failure = std::current_exception();
				cancellation.request_stop();
			}
		});
	}
	int attempt = 0;
	uint64_t corrupt = 0;
	while (!token.stop_requested()) {
		try {
			if (!receipts.joinable()) {
				advance_snapshot();
				updates(token);
			}
			if (auto count = queue_.corrupted(); count > corrupt) {
				report_loss("corrupt_fact_record", count - corrupt);
				corrupt = count;
			}
			if (!deliver_facts(token, dispatch)) {
				sleep_for(token, 100ms);
				continue;
			}
			dispatch.delivered();
			attempt = 0;
		} catch (const std::exception& e) {
			if (token.stop_requested())
				break;
			retries_.Increment();
			log_.warn("retrying fact delivery",
			          {{"err", e}, {"attempt", attempt}, {"replay", dispatch.replaying()}});
			dispatch.failed(retry_);
			sleep_for(token, 10ms);
			attempt = std::min(30, attempt + 1);
		}
	}
	if (receipts.joinable())
		receipts.join();
	if (failure)
		std::rethrow_exception(failure);
}

void FactRuntime::control(std::stop_token stop) {
	v1::PlanRequest req;
	req.set_host_id(host_);
	req.set_job_id(options_.job_id);
	req.set_control_version(2);
	uint64_t policy_epoch = 0;
	auto refresh_profile = Clock::time_point::min();
	auto observe_apply = [&](Clock::time_point started, const char* state) {
		const auto& tier = options_.cluster_tier;
		apply_latency_
		        .Add({{"tier", tier.empty() ? "custom" : tier}, {"outcome", state}},
		             std::vector<double>{.0001, .001, .005, .01, .05, .1, .5, 1, 5, 10})
		        .Observe(std::chrono::duration<double>(Clock::now() - started).count());
	};
	std::pair<std::string, uint64_t> last;
	v1::PlanAssignment active;
	std::map<std::string, std::pair<uint64_t, Clock::time_point>> applied;
	auto last_usage = source_->usage();
	std::map<std::string, linux_source::ProgramTimings> initial_programs;
	uint64_t events = event_count_.load(), bytes = exported_bytes_.load();
	auto next = Clock::now();
	auto last_cpu = std::clock();
	auto last_tick = next;
	auto losses = [this] { return pipeline_.dropped_count() + gaps_.load(std::memory_order_relaxed); };
	auto drops = losses();
	auto activated = Clock::time_point{};
	policy::CaiTelemetry health, before;
	int64_t started_ns = 0;
	auto audit = [&](const v1::PlanAssignment& plan, const char* state, const char* reason) {
		if (plan.plan_id().empty())
			return;
		v1::PlanOutcome receipt;
		receipt.set_job_id(req.job_id());
		receipt.set_host(host_);
		receipt.set_diagnosis_id(plan.diagnosis_id());
		receipt.set_revision(plan.revision());
		receipt.set_policy_epoch(plan.policy_epoch());
		receipt.set_plan_id(plan.plan_id());
		receipt.set_observed_ns(unix_nano(now()));
		receipt.set_state(state);
		receipt.set_reason(reason);
		receipt.set_fence(plan.fence());
		if (plan.plan().has_incremental_cost())
			*receipt.mutable_estimated_cost() = plan.plan().incremental_cost();
		if (receipt.state() == "REVOKED")
			receipt.set_revocation_epoch(plan.policy_epoch() + 1);
		if (active.plan_id() == plan.plan_id() && activated != Clock::time_point{}) {
			receipt.set_started_ns(started_ns);
			receipt.set_closed_gaps(active.closed_gaps());
			if (receipt.state() == "REVOKED" || receipt.state() == "EXPIRED" ||
			    receipt.state() == "FAILED") {
				receipt.set_stopped_ns(receipt.observed_ns());
			}
			if (receipt.stopped_ns() && last_tick > activated) {
				receipt.set_shared_cost_measurement(true);
				auto& cost = *receipt.mutable_incremental_cost();
				auto delta = [](uint64_t value, uint64_t initial) {
					return value - std::min(value, initial);
				};
				auto ppm = [](double ratio) {
					return static_cast<uint64_t>(std::clamp(ratio, 0.0, 1024.0) * 1000000);
				};
				cost.set_user_cpu_ppm(ppm(health.cpu_ratio - before.cpu_ratio));
				if (health.bpf_runtime_known && before.bpf_runtime_known)
					cost.set_bpf_cpu_ppm(ppm(health.bpf_cpu_ratio - before.bpf_cpu_ratio));
				if (health.rss_bytes && before.rss_bytes && health.rss_bytes != UINT64_MAX &&
				    before.rss_bytes != UINT64_MAX)
					cost.set_rss_bytes(delta(health.rss_bytes, before.rss_bytes));
				cost.set_map_bytes(delta(health.map_bytes, before.map_bytes));
				cost.set_queue_ppm(ppm(health.queue_saturation - before.queue_saturation));
				cost.set_export_bytes_per_second(
				        delta(health.export_bytes_per_second, before.export_bytes_per_second));
			}
			receipt.set_duration_ns(
			        std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - activated).count());
			if (receipt.stopped_ns()) {
				if (!initial_programs.empty()) {
					for (const auto& [name, current] : source_->program_timings()) {
						const auto start = initial_programs.find(name);
						if (start == initial_programs.end())
							continue;
						if (auto cost = current.cpu_ppm(start->second))
							accounting_.record_bpf(plan.plan_id(), name, *cost);
					}
				}
				if (!flush(stop).ok())
					log_.warn("pending probe flush failed", {{"plan_id", plan.plan_id()}});
				if (!accounting_.finalize(receipt))
					log_.warn("probe delivery reconciliation unavailable",
					          {{"plan_id", plan.plan_id()}});
			}
		}
		if (receipt.state() == "APPLIED")
			*receipt.mutable_active_probes() = plan.plan().sources();
		try {
			persist_outcome(receipt);
			if (receipt.delivery_revision())
				accounting_.published(receipt.plan_id());
		} catch (const std::exception& e) {
			if (receipt.delivery_revision())
				accounting_.ack_correction(receipt.plan_id());
			log_.error("probe outcome persistence failed",
			           {{"err", e}, {"state", state}, {"plan_id", plan.plan_id()}});
		}
	};
	health.max_rss_bytes = options_.max_rss_bytes;
	health.max_map_bytes = options_.max_map_bytes;
	health.max_cpu_ratio = options_.max_cpu_ratio;
	health.max_bpf_cpu_ratio = options_.max_bpf_cpu_ratio;
	health.require_bpf_measurement = options_.require_bpf_measurement;
	health.max_export_bytes_per_second = options_.max_export_bytes_per_second;
	health.max_event_rate = options_.events_per_second;
	auto update = [&](bool cancel) {
		try {
			auto action = cancel ? controller_.kill(Clock::now()) : controller_.step(Clock::now(), health);
			if (action.probes_changed && active.has_plan() && action.state != policy::CaiState::targeted) {
				audit(active,
				      action.state == policy::CaiState::cooldown && !cancel ? "EXPIRED" : "REVOKED",
				      controller_.queue_limited() ? "queue_pressure" : "baseline_restored");
				policy_epoch = std::max(policy_epoch, active.policy_epoch() + 1);
				active.Clear();
			}
			return action;
		} catch (const Error& e) {
			capture_.cancel();
			capture_allowed_ = false;
			log_.warn("probe withdrawal failed", {{"err", e}});
			report_loss("probe_withdrawal_failed", 1);
			return policy::CaiAction{.state = controller_.state()};
		}
	};
	auto sample = [&](Clock::time_point t) {
		health.kill_switch = (admitted_ && !admitted_()) ||
		                     freeze_state(options_.kill_file) != FreezeState::active ||
		                     (active.has_plan() && permit_ && !permit_->current());
		health.queue_saturation =
		        std::max(static_cast<double>(queue_.bytes()) / max_bytes_,
		                 static_cast<double>(outcomes_.bytes()) / std::min<int64_t>(max_bytes_, 4 << 20));
		if (t - last_tick >= 1s) {
			auto current = std::clock();
			auto interval = std::chrono::duration<double>(t - last_tick).count();
			auto usage = source_->usage();
			auto ratio = usage.runtime_ratio(last_usage);
			health.bpf_runtime_known = ratio.has_value();
			health.bpf_cpu_ratio = ratio.value_or(0);
			bpf_known_.Set(health.bpf_runtime_known ? 1 : 0);
			health.map_bytes = usage.map_bytes;
			health.ring_saturation = usage.ring_saturation;
			last_usage = usage;
			auto new_events = event_count_.load(), new_bytes = exported_bytes_.load();
			health.event_rate = static_cast<uint64_t>((new_events - events) / interval);
			health.export_bytes_per_second = static_cast<uint64_t>((new_bytes - bytes) / interval);
			events = new_events;
			bytes = new_bytes;
			uint64_t pages = 0, resident = 0;
			const auto page_size = ::sysconf(_SC_PAGESIZE);
			if (std::ifstream("/proc/self/statm") >> pages >> resident && page_size > 0)
				health.rss_bytes = resident * static_cast<uint64_t>(page_size);
			else
				health.rss_bytes = health.max_rss_bytes ? UINT64_MAX : 0;
			health.cpu_ratio = static_cast<double>(current - last_cpu) / CLOCKS_PER_SEC /
			                   std::chrono::duration<double>(t - last_tick).count();
			last_cpu = current;
			last_tick = t;
			auto observed = losses();
			health.conflict_detected = drops != observed || write_error_.load();
			drops = observed;
		}
		if (!source_->usage().bpf_runtime_known) {
			health.bpf_runtime_known = false;
			bpf_known_.Set(0);
		}
		health.conflict_detected |= write_error_.load() || losses() != drops;
	};
	do {
		const auto t = Clock::now();
		sample(t);
		auto action = update(false);
		const auto current_state = controller_.state();
		queue_limited_.Set(controller_.queue_limited() ? 1 : 0);
		if (current_state != policy::CaiState::targeted && current_state != policy::CaiState::baseline)
			capture_.cancel();
		capture_allowed_ = health.healthy() && (current_state == policy::CaiState::baseline ||
		                                        current_state == policy::CaiState::targeted);
		{
			std::lock_guard lock(telemetry_mutex_);
			if (telemetry_.policy_state() != policy::to_string(current_state)) {
				telemetry_.set_policy_state(policy::to_string(current_state));
				policy_changed_ = true;
			}
			telemetry_.set_cpu_ratio(health.cpu_ratio);
			telemetry_.set_bpf_cpu_ratio(health.bpf_runtime_known ? health.bpf_cpu_ratio : -1);
			telemetry_.set_rss_bytes(health.rss_bytes);
			telemetry_.set_map_bytes(health.map_bytes);
			telemetry_.set_queue_saturation(health.queue_saturation);
			telemetry_.set_event_rate(health.event_rate);
		}
		if (action.probes_changed)
			log_.info("restored baseline probes", {{"state", policy::to_string(action.state)}});
		state_.Set(static_cast<int>(controller_.state()));
		if (t < next || !health.allows_expansion())
			continue;
		next = t + 2s;
		v1::PlanAssignment assigned;
		try {
			req.set_active_capture_ref(active.plan_id());
			req.clear_feedback_profile();
			if (options_.probe_profile && t >= refresh_profile)
				req.set_feedback_profile(causality::profile_key(*options_.probe_profile));
			assigned = transport_->poll_plan(stop, req);
			if (!req.feedback_profile().empty() && assigned.feedback_profile() == req.feedback_profile()) {
				std::lock_guard lock(telemetry_mutex_);
				feedback_.set_feedback_profile(assigned.feedback_profile());
				*feedback_.mutable_feedback() = assigned.feedback();
				refresh_profile = t + 60s;
			}
		} catch (const std::exception& e) {
			if (stop.stop_requested())
				break;
			log_.warn("probe control unavailable", {{"err", e}});
			capture_.cancel();
			capture_allowed_ = false;
			update(true);
			continue;
		}
		if (stop.stop_requested())
			break;
		sample(Clock::now());
		if ((assigned.has_plan() || assigned.revoked()) && assigned.policy_epoch() < policy_epoch)
			continue;
		if (active.has_plan() && assigned.closed_gaps())
			active.set_closed_gaps(std::min(assigned.closed_gaps(),
			                                static_cast<uint32_t>(active.plan().covered_gaps_size())));
		if (assigned.revoked())
			policy_epoch = std::max(policy_epoch, assigned.policy_epoch());
		if (assigned.revoked() || !health.allows_expansion() || !assigned.has_plan() ||
		    assigned.expires_ns() <= unix_nano(now())) {
			if (controller_.state() == policy::CaiState::targeted) {
				capture_.cancel();
				capture_allowed_ = false;
				update(true);
			}
			continue;
		}
		if ((!assigned.plan().planner_version().empty() &&
		     (!assigned.fence() || assigned.fence() >= INT64_MAX ||
		      assigned.policy_epoch() != 2 * assigned.fence() || assigned.grant_start_ns() <= 0 ||
		      assigned.grant_start_ns() >= assigned.expires_ns() ||
		      assigned.plan_id() != causality::plan_identifier(assigned.diagnosis_id(), assigned.revision(),
		                                                       assigned.plan(), assigned.policy_epoch()))) ||
		    !is_lower_hex(assigned.diagnosis_id(), 64) || !assigned.revision()) {
			capture_.cancel();
			capture_allowed_ = false;
			update(true);
			continue;
		}
		if (assigned.policy_epoch() && assigned.policy_epoch() == policy_epoch)
			continue;
		std::erase_if(applied, [&](const auto& item) { return t >= item.second.second; });
		const auto key = std::pair{assigned.diagnosis_id(), assigned.revision()};
		if (auto previous = applied.find(key.first);
		    previous != applied.end() && key.second <= previous->second.first)
			continue;
		if (applied.size() >= 256)
			continue;
		if (controller_.state() == policy::CaiState::targeted && key != last) {
			capture_.cancel();
			capture_allowed_ = false;
			update(true);
		}
		if (controller_.state() != policy::CaiState::baseline || key == last || assigned.round() >= 3)
			continue;
		policy_epoch = std::max(policy_epoch, assigned.policy_epoch());
		const auto& plan = assigned.plan();
		if (plan.host() != host_ || plan.provider() != "etrace-linux" || plan.sources_size() > 8)
			continue;
		auto capabilities = catalog(source_->capabilities(), options_);
		const auto received = Clock::now();
		auto remaining = (assigned.expires_ns() - unix_nano(now())) / 1000000000;
		if (remaining <= 0 || remaining > 300)
			continue;
		capabilities.set_host_id(host_);
		capabilities.set_job_id(options_.job_id);
		auto allowed =
		        causality::authorized_plan(plan, capabilities, options_.events_per_second,
		                                   options_.max_active_sources, static_cast<uint32_t>(remaining));
		if (!allowed) {
			audit(assigned, "REJECTED", "local_policy_mismatch");
			continue;
		}
		auto deadline = received + std::chrono::seconds(remaining);
		if (permit_) {
			try {
				deadline = std::min(deadline, permit_->acquire(std::chrono::seconds(remaining)));
			} catch (const std::exception&) {
				audit(assigned, "REJECTED", "activation_permit_denied");
				continue;
			}
			if (stop.stop_requested() || (admitted_ && !admitted_()) || !permit_->current() ||
			    Clock::now() >= deadline) {
				audit(assigned, "REJECTED", "activation_permit_withdrawn");
				continue;
			}
		}
		source_->grant_deadline(deadline);
		audit(assigned, "ACCEPTED", "local_policy_verified");
		initial_programs = source_->program_timings();
		for (const auto& capability : capabilities.capabilities().sources())
			if (capability.active())
				initial_programs.erase(capability.name());
		const auto started = Clock::now();
		try {
			action = controller_.apply_plan(Clock::now(), *allowed, health);
		} catch (const Error& e) {
			observe_apply(started, "failed");
			log_.warn("targeted probes unavailable", {{"err", e}, {"diagnosis", assigned.diagnosis_id()}});
			update(true);
			report_loss("probe_reconfiguration_failed", 1);
			audit(assigned, "FAILED", "probe_reconfiguration_failed");
			continue;
		}
		if (!action.probes_changed) {
			observe_apply(started, "rejected");
			audit(assigned, "REJECTED", "controller_declined");
			continue;
		}
		last = key;
		applied[key.first] = {key.second, Clock::now() + 300s};
		active = assigned;
		activated = Clock::now();
		started_ns = unix_nano(now());
		before = health;
		accounting_.start(assigned, capabilities.capabilities());
		const auto probes = source_->capabilities();
		if (stop.stop_requested() || (admitted_ && !admitted_()) || (permit_ && !permit_->current()) ||
		    !std::ranges::all_of(allowed->sources(), [&](auto& name) {
			    return std::ranges::any_of(probes.sources,
			                               [&](auto& c) { return c.name() == name && c.active(); });
		    })) {
			observe_apply(started, "failed");
			audit(assigned, "FAILED", "activation_unconfirmed");
			active.Clear();
			update(true);
			continue;
		}
		observe_apply(started, "applied");
		audit(assigned, "APPLIED", "activation_verified");
		capture_.arm(assigned, unix_nano(now()), controller_.history());
		log_.info("targeted probes enabled", {{"diagnosis", last.first},
		                                      {"history_events", controller_.history().size()},
		                                      {"ttl_seconds", remaining},
		                                      {"sources", allowed->sources_size()}});
	} while (sleep_for(stop, 200ms));
	update(true);
}

}  // namespace etrace::agent
