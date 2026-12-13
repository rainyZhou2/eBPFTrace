#include "agent/source/memory/vm_reclaim.h"

#include <format>

namespace etrace::agent::memory {
namespace {

const char* kind_name(VmEventKind k) {
	switch (k) {
		case VmEventKind::page_fault_major:
			return "page_fault_major";
		case VmEventKind::page_fault_minor:
			return "page_fault_minor";
		case VmEventKind::direct_reclaim:
			return "direct_reclaim";
		case VmEventKind::compaction:
			return "compaction";
	}
	return "vm_unknown";
}

}  // namespace

VmReclaimSource::VmReclaimSource(bool hooks_available) : available_(hooks_available) {}

causality::CapabilitySet VmReclaimSource::capabilities() const {
	causality::CapabilitySet set;
	set.provider = "etrace-memory";
	causality::v1::SourceCapability cap;
	cap.set_name("vm_reclaim");
	cap.set_active(running_.load(std::memory_order_relaxed));
	cap.set_configurable(available_);
	cap.set_estimated_events_per_second(300);
	if (!available_) {
		cap.set_unavailable_reason("missing_vmscan_or_fault_hooks");
	}
	cap.add_resolves("incomplete_execution_model");
	set.sources.push_back(std::move(cap));
	return set;
}

causality::Status VmReclaimSource::start(const causality::SourceConfig& cfg, causality::IEventSink& sink) {
	if (!available_) {
		return causality::Status::Unavailable("vm reclaim hooks unavailable");
	}
	cfg_ = cfg;
	sink_ = &sink;
	running_.store(true, std::memory_order_release);
	return causality::Status::Ok();
}

causality::Status VmReclaimSource::reconfigure(const causality::ProbePolicy& policy) {
	policy_epoch_.store(policy.policy_epoch, std::memory_order_relaxed);
	return causality::Status::Ok();
}

void VmReclaimSource::stop() noexcept {
	running_.store(false, std::memory_order_release);
	sink_ = nullptr;
}

causality::Status VmReclaimSource::record_interval(uint32_t tgid, uint32_t tid, uint64_t start_time_ns,
                                                   uint64_t cgroup_id, VmEventKind kind, uint64_t begin_ns,
                                                   uint64_t end_ns) {
	if (!running_.load(std::memory_order_acquire) || !sink_) {
		return causality::Status::Unavailable("vm reclaim source not running");
	}
	causality::v1::Event ev;
	ev.mutable_id()->set_source_instance(std::format("{}-memory", cfg_.host_id));
	ev.set_schema_version(1);
	ev.set_host_id(cfg_.host_id);
	ev.set_job_id(cfg_.job_id);
	ev.set_provider("etrace-memory");
	ev.set_policy_epoch(policy_epoch_.load(std::memory_order_relaxed));
	ev.mutable_stamp()->set_domain("monotonic");
	ev.mutable_stamp()->set_raw_ns(begin_ns);

	auto* actor = ev.mutable_actor();
	actor->set_kind("thread");
	actor->set_opaque_id(std::format("{}:{}", tgid, tid));
	actor->set_generation(start_time_ns);
	actor->set_scope(cfg_.host_id);

	auto* res = ev.add_resources();
	res->set_kind("cgroup_memory");
	res->set_opaque_id(std::format("{}:{}", cgroup_id, kind_name(kind)));
	res->set_generation(1);
	res->set_scope(cfg_.host_id);

	auto* obs = ev.mutable_observation();
	obs->set_kind(causality::v1::ObservedInterval::OFF_CPU_BLOCKED);
	obs->mutable_end()->set_domain("monotonic");
	obs->mutable_end()->set_raw_ns(end_ns);
	return sink_->emit(std::move(ev));
}

}  // namespace etrace::agent::memory
