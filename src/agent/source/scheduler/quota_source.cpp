#include "agent/source/scheduler/quota_source.h"

#include <format>

namespace etrace::agent::scheduler {
namespace {

causality::v1::Identity thread_identity(const ThreadKey& k, std::string_view host_id) {
	causality::v1::Identity id;
	id.set_kind("thread");
	id.set_opaque_id(std::format("{}:{}", k.tgid, k.tid));
	id.set_generation(k.start_time_ns);
	id.set_scope(std::string(host_id));
	id.set_partial(k.start_time_ns == 0);
	return id;
}

}  // namespace

QuotaSchedulerSource::QuotaSchedulerSource(bool sched_available, bool quota_hooks_available)
    : sched_available_(sched_available), quota_available_(quota_hooks_available) {}

causality::CapabilitySet QuotaSchedulerSource::capabilities() const {
	causality::CapabilitySet set;
	set.provider = "etrace-sched";

	causality::v1::SourceCapability base;
	base.set_name("sched_state_machine");
	base.set_active(running_.load(std::memory_order_relaxed));
	base.set_configurable(sched_available_);
	base.set_estimated_events_per_second(500);
	if (!sched_available_) {
		base.set_unavailable_reason("missing_sched_tracepoints");
	}
	base.add_resolves("incomplete_execution_model");
	set.sources.push_back(std::move(base));

	causality::v1::SourceCapability quota;
	quota.set_name("cgroup_quota");
	quota.set_active(running_.load(std::memory_order_relaxed) && quota_available_);
	quota.set_configurable(quota_available_);
	quota.set_estimated_events_per_second(100);
	if (!quota_available_) {
		quota.set_unavailable_reason("missing_cgroup_quota_hooks");
	}
	quota.add_resolves("incomplete_wait_predicate");
	quota.add_prerequisites("sched_state_machine");
	set.sources.push_back(std::move(quota));
	return set;
}

causality::Status QuotaSchedulerSource::start(const causality::SourceConfig& cfg, causality::IEventSink& sink) {
	if (!sched_available_) {
		return causality::Status::Unavailable("scheduler tracepoints unavailable");
	}
	cfg_ = cfg;
	sink_ = &sink;
	running_.store(true, std::memory_order_release);
	return causality::Status::Ok();
}

causality::Status QuotaSchedulerSource::reconfigure(const causality::ProbePolicy& policy) {
	policy_epoch_.store(policy.policy_epoch, std::memory_order_relaxed);
	return causality::Status::Ok();
}

void QuotaSchedulerSource::stop() noexcept {
	running_.store(false, std::memory_order_release);
	sink_ = nullptr;
}

causality::Status QuotaSchedulerSource::emit_transition(const TransitionRecord& rec, const std::string& reason,
                                                        const std::string& wait_id, const std::string& runnable_id) {
	if (!rec.valid || !sink_) {
		return causality::Status::Ok();
	}
	causality::v1::Event ev;
	ev.mutable_id()->set_source_instance(std::format("{}-sched", cfg_.host_id));
	ev.set_schema_version(1);
	ev.set_host_id(cfg_.host_id);
	ev.set_job_id(cfg_.job_id);
	ev.set_provider("etrace-sched");
	ev.set_policy_epoch(policy_epoch_.load(std::memory_order_relaxed));
	ev.mutable_stamp()->set_domain("monotonic");
	ev.mutable_stamp()->set_raw_ns(rec.end_ns);

	auto tid = thread_identity(rec.thread, cfg_.host_id);
	*ev.mutable_actor() = tid;
	*ev.add_resources() = std::move(tid);

	auto* tr = ev.mutable_transition();
	tr->set_previous(rec.previous);
	tr->set_next(rec.next);
	tr->set_reason(reason);
	tr->set_cpu(rec.cpu);
	if (!wait_id.empty()) {
		tr->set_wait_id(wait_id);
	}
	if (!runnable_id.empty()) {
		tr->set_runnable_id(runnable_id);
	}
	return sink_->emit(std::move(ev));
}

causality::Status QuotaSchedulerSource::on_switch_in(const ThreadKey& k, uint64_t ts_ns, uint32_t cpu,
                                                     const std::string& runnable_id) {
	if (!running_.load(std::memory_order_acquire)) {
		return causality::Status::Unavailable("scheduler source not running");
	}
	TransitionRecord rec;
	{
		std::lock_guard lock(mu_);
		rec = sm_.on_switch_in(k, ts_ns, cpu);
	}
	return emit_transition(rec, "sched_switch_in", "", runnable_id);
}

causality::Status QuotaSchedulerSource::on_switch_out(const ThreadKey& k, uint64_t ts_ns, bool runnable, uint32_t cpu,
                                                      const std::string& wait_or_runnable_id) {
	if (!running_.load(std::memory_order_acquire)) {
		return causality::Status::Unavailable("scheduler source not running");
	}
	TransitionRecord rec;
	{
		std::lock_guard lock(mu_);
		rec = sm_.on_switch_out(k, ts_ns, runnable, cpu);
	}
	return emit_transition(rec, runnable ? "sched_preempt" : "sched_block", runnable ? "" : wait_or_runnable_id,
	                       runnable ? wait_or_runnable_id : "");
}

causality::Status QuotaSchedulerSource::on_wakeup(const ThreadKey& k, uint64_t ts_ns, const std::string& wait_id) {
	if (!running_.load(std::memory_order_acquire)) {
		return causality::Status::Unavailable("scheduler source not running");
	}
	TransitionRecord rec;
	{
		std::lock_guard lock(mu_);
		rec = sm_.on_wakeup(k, ts_ns);
	}
	return emit_transition(rec, "sched_wakeup", wait_id, "");
}

causality::Status QuotaSchedulerSource::on_cgroup_throttle(const ThreadKey&, const CgroupQuotaSnapshot& quota,
                                                           uint64_t begin_ns, uint64_t end_ns) {
	if (!running_.load(std::memory_order_acquire) || !sink_) {
		return causality::Status::Unavailable("scheduler source not running");
	}
	if (!quota_available_)
		return causality::Status::Unavailable("quota observations unavailable");
	if (!quota.cgroup_id || begin_ns >= end_ns)
		return causality::Status::Invalid("invalid quota observation");
	causality::v1::Event ev;
	ev.mutable_id()->set_source_instance(std::format("{}-sched", cfg_.host_id));
	ev.set_schema_version(1);
	ev.set_host_id(cfg_.host_id);
	ev.set_job_id(cfg_.job_id);
	ev.set_provider("etrace-sched");
	ev.set_policy_epoch(policy_epoch_.load(std::memory_order_relaxed));
	ev.mutable_stamp()->set_domain("monotonic");
	ev.mutable_stamp()->set_raw_ns(begin_ns);

	auto* cg = ev.add_resources();
	cg->set_kind("cgroup_cpu");
	cg->set_opaque_id(std::to_string(quota.cgroup_id));
	cg->set_scope(cfg_.host_id);
	cg->set_partial(true);
	auto* counters = ev.add_resources();
	counters->set_kind("cpu_stat_snapshot");
	counters->set_opaque_id(std::format("{}:{}", quota.nr_throttled, quota.throttled_usec));
	counters->set_scope(cfg_.host_id);
	counters->set_partial(true);

	auto* slice = ev.mutable_execution();
	slice->set_kind(causality::v1::RESOURCE_SERVICE);
	slice->mutable_end()->set_domain("monotonic");
	slice->mutable_end()->set_raw_ns(end_ns);
	return sink_->emit(std::move(ev));
}

}  // namespace etrace::agent::scheduler
