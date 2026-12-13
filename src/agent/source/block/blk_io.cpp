#include "agent/source/block/blk_io.h"

#include <format>

namespace etrace::agent::block {

BlockIoSource::BlockIoSource(bool hooks_available) : available_(hooks_available) {}

causality::CapabilitySet BlockIoSource::capabilities() const {
	causality::CapabilitySet set;
	set.provider = "etrace-block";
	causality::v1::SourceCapability cap;
	cap.set_name("block_io");
	cap.set_active(running_.load(std::memory_order_relaxed));
	cap.set_configurable(available_);
	cap.set_estimated_events_per_second(300);
	if (!available_) {
		cap.set_unavailable_reason("missing_block_rq_tracepoints");
	}
	cap.add_resolves("incomplete_execution_model");
	set.sources.push_back(std::move(cap));
	return set;
}

causality::Status BlockIoSource::start(const causality::SourceConfig& cfg, causality::IEventSink& sink) {
	if (!available_) {
		return causality::Status::Unavailable("block I/O hooks unavailable");
	}
	cfg_ = cfg;
	sink_ = &sink;
	running_.store(true, std::memory_order_release);
	return causality::Status::Ok();
}

causality::Status BlockIoSource::reconfigure(const causality::ProbePolicy& policy) {
	policy_epoch_.store(policy.policy_epoch, std::memory_order_relaxed);
	return causality::Status::Ok();
}

void BlockIoSource::stop() noexcept {
	running_.store(false, std::memory_order_release);
	sink_ = nullptr;
}

causality::Status BlockIoSource::record_io(const BlockRequestKey& req, uint32_t tgid, uint32_t tid,
                                           uint64_t start_time_ns, uint64_t issue_ns, uint64_t complete_ns,
                                           bool partial_completion) {
	if (!running_.load(std::memory_order_acquire) || !sink_) {
		return causality::Status::Unavailable("block I/O source not running");
	}
	causality::v1::Event ev;
	ev.mutable_id()->set_source_instance(std::format("{}-block", cfg_.host_id));
	ev.set_schema_version(1);
	ev.set_host_id(cfg_.host_id);
	ev.set_job_id(cfg_.job_id);
	ev.set_provider("etrace-block");
	ev.set_policy_epoch(policy_epoch_.load(std::memory_order_relaxed));
	ev.mutable_stamp()->set_domain("monotonic");
	ev.mutable_stamp()->set_raw_ns(issue_ns);

	auto* res = ev.add_resources();
	res->set_kind("block_request");
	res->set_opaque_id(std::format("{}:{}", req.queue_or_device, req.request_token));
	res->set_generation(req.generation);
	res->set_scope(cfg_.host_id);
	res->set_partial(partial_completion || req.generation == 0);

	if (tgid != 0 && tid != 0) {
		auto* actor = ev.mutable_actor();
		actor->set_kind("thread");
		actor->set_opaque_id(std::format("{}:{}", tgid, tid));
		actor->set_generation(start_time_ns);
		actor->set_scope(cfg_.host_id);
		actor->set_partial(start_time_ns == 0);
	}

	auto* slice = ev.mutable_execution();
	slice->set_kind(causality::v1::RESOURCE_SERVICE);
	slice->mutable_end()->set_domain("monotonic");
	slice->mutable_end()->set_raw_ns(complete_ns);
	slice->set_predecessors_complete(!partial_completion);
	return sink_->emit(std::move(ev));
}

}  // namespace etrace::agent::block
