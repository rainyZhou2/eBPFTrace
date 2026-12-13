#include "agent/source/rdma/verbs_rdma.h"

#include <format>

namespace etrace::agent::rdma {

VerbsRdmaSource::VerbsRdmaSource(bool hooks_available) : available_(hooks_available) {}

causality::CapabilitySet VerbsRdmaSource::capabilities() const {
	causality::CapabilitySet set;
	set.provider = "etrace-rdma";
	causality::v1::SourceCapability cap;
	cap.set_name("rdma_verbs");
	cap.set_active(running_.load(std::memory_order_relaxed));
	cap.set_configurable(available_);
	cap.set_estimated_events_per_second(500);
	if (!available_) {
		cap.set_unavailable_reason("missing_rdma_verbs_or_socket_hooks");
	}
	cap.add_resolves("network_cause_unknown");
	set.sources.push_back(std::move(cap));
	return set;
}

causality::Status VerbsRdmaSource::start(const causality::SourceConfig& cfg, causality::IEventSink& sink) {
	if (!available_) {
		return causality::Status::Unavailable("rdma hooks unavailable");
	}
	cfg_ = cfg;
	sink_ = &sink;
	running_.store(true, std::memory_order_release);
	return causality::Status::Ok();
}

causality::Status VerbsRdmaSource::reconfigure(const causality::ProbePolicy& policy) {
	policy_epoch_.store(policy.policy_epoch, std::memory_order_relaxed);
	return causality::Status::Ok();
}

void VerbsRdmaSource::stop() noexcept {
	running_.store(false, std::memory_order_release);
	sink_ = nullptr;
}

causality::Status VerbsRdmaSource::record_event(const WorkRequestKey& wr, uint32_t tgid, uint32_t tid,
                                                uint64_t start_time_ns,
                                                causality::v1::RdmaActivity::Action action,
                                                causality::v1::Outcome outcome, uint64_t ts_ns) {
	if (!running_.load(std::memory_order_acquire) || !sink_) {
		return causality::Status::Unavailable("rdma source not running");
	}
	causality::v1::Event ev;
	ev.mutable_id()->set_source_instance(std::format("{}-rdma", cfg_.host_id));
	ev.set_schema_version(1);
	ev.set_host_id(cfg_.host_id);
	ev.set_job_id(cfg_.job_id);
	ev.set_provider("etrace-rdma");
	ev.set_policy_epoch(policy_epoch_.load(std::memory_order_relaxed));
	ev.mutable_stamp()->set_domain("monotonic");
	ev.mutable_stamp()->set_raw_ns(ts_ns);

	auto* actor = ev.mutable_actor();
	actor->set_kind("thread");
	actor->set_opaque_id(std::format("{}:{}", tgid, tid));
	actor->set_generation(start_time_ns);
	actor->set_scope(cfg_.host_id);
	actor->set_partial(start_time_ns == 0);

	auto* res = ev.add_resources();
	res->set_kind("rdma_wr");
	res->set_opaque_id(std::format("{}:qp{}:wr{}", wr.device_port, wr.qp_num, wr.wr_id));
	res->set_generation(wr.generation);
	res->set_scope(cfg_.host_id);
	res->set_partial(wr.generation == 0);

	auto* act = ev.mutable_rdma();
	act->set_action(action);
	act->set_outcome(outcome);
	return sink_->emit(std::move(ev));
}

}  // namespace etrace::agent::rdma
