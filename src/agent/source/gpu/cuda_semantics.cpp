#include "agent/source/gpu/cuda_semantics.h"

#include <format>

namespace etrace::agent::gpu {

CudaSemanticsSource::CudaSemanticsSource(bool host_uprobes_available) : available_(host_uprobes_available) {}

causality::CapabilitySet CudaSemanticsSource::capabilities() const {
	causality::CapabilitySet set;
	set.provider = "etrace-cuda";
	causality::v1::SourceCapability cap;
	cap.set_name("cuda_semantics");
	cap.set_active(running_.load(std::memory_order_relaxed));
	cap.set_configurable(available_);
	cap.set_estimated_events_per_second(500);
	if (!available_) {
		cap.set_unavailable_reason("missing_cuda_uprobes_or_cupti");
	}
	cap.add_resolves("missing_cuda_stream_order");
	cap.add_resolves("incomplete_execution_model");
	set.sources.push_back(std::move(cap));
	return set;
}

causality::Status CudaSemanticsSource::start(const causality::SourceConfig& cfg, causality::IEventSink& sink) {
	if (!available_) {
		return causality::Status::Unavailable("CUDA semantics hooks unavailable");
	}
	cfg_ = cfg;
	sink_ = &sink;
	running_.store(true, std::memory_order_release);
	return causality::Status::Ok();
}

causality::Status CudaSemanticsSource::reconfigure(const causality::ProbePolicy& policy) {
	policy_epoch_.store(policy.policy_epoch, std::memory_order_relaxed);
	return causality::Status::Ok();
}

void CudaSemanticsSource::stop() noexcept {
	running_.store(false, std::memory_order_release);
	sink_ = nullptr;
}

causality::v1::Identity CudaSemanticsSource::stream_identity(const StreamKey& s) const {
	causality::v1::Identity id;
	id.set_kind("cuda_stream");
	if (s.kind == StreamKind::ptds) {
		id.set_opaque_id(std::format("ctx{}:ptds:tid{}", s.context_id, s.thread_tid));
	} else {
		id.set_opaque_id(std::format("ctx{}:s{}", s.context_id, s.stream_handle));
	}
	id.set_generation(s.generation);
	id.set_scope(cfg_.host_id);
	id.set_partial(s.context_id == 0);
	return id;
}

causality::Status CudaSemanticsSource::record_launch(const StreamKey& stream, uint64_t correlation_id,
                                                     uint64_t begin_ns, uint64_t end_ns,
                                                     uint64_t graph_launch_instance) {
	if (!running_.load(std::memory_order_acquire) || !sink_) {
		return causality::Status::Unavailable("cuda semantics source not running");
	}
	uint64_t seq = 0;
	uint64_t instance = graph_launch_instance;
	{
		std::lock_guard lock(mu_);
		seq = ++stream_seq_[stream.stream_handle];
		known_streams_[stream.stream_handle] = stream;
		if (instance == 0) {
			instance = ++next_graph_instance_;
		}
	}

	causality::v1::Event ev;
	ev.mutable_id()->set_source_instance(std::format("{}-cuda", cfg_.host_id));
	ev.set_schema_version(1);
	ev.set_host_id(cfg_.host_id);
	ev.set_job_id(cfg_.job_id);
	ev.set_provider("etrace-cuda");
	ev.set_policy_epoch(policy_epoch_.load(std::memory_order_relaxed));
	ev.mutable_stamp()->set_domain("cuda");
	ev.mutable_stamp()->set_raw_ns(begin_ns);

	auto sid = stream_identity(stream);
	*ev.mutable_actor() = sid;
	*ev.add_resources() = std::move(sid);

	auto* act = ev.mutable_activity();
	act->set_activity_kind(graph_launch_instance ? "cuda_graph_launch" : "cuda_kernel");
	act->set_correlation_id(correlation_id);
	act->mutable_end()->set_domain("cuda");
	act->mutable_end()->set_raw_ns(end_ns);
	act->set_stream_sequence(seq);
	act->set_launch_instance(instance);
	act->set_predecessors_complete(true);
	return sink_->emit(std::move(ev));
}

EventRecordBinding CudaSemanticsSource::record_event(const StreamKey& stream, uint64_t event_handle,
                                                     uint64_t ts_ns) {
	EventRecordBinding binding;
	{
		std::lock_guard lock(mu_);
		auto& existing = event_records_[event_handle];
		existing.event_handle = event_handle;
		existing.record_generation += 1;
		existing.stream_handle = stream.stream_handle;
		existing.stream_sequence = stream_seq_[stream.stream_handle];
		binding = existing;
	}
	if (running_.load(std::memory_order_acquire) && sink_) {
		causality::v1::Event ev;
		ev.mutable_id()->set_source_instance(std::format("{}-cuda", cfg_.host_id));
		ev.set_schema_version(1);
		ev.set_host_id(cfg_.host_id);
		ev.set_job_id(cfg_.job_id);
		ev.set_provider("etrace-cuda");
		ev.mutable_stamp()->set_domain("cuda");
		ev.mutable_stamp()->set_raw_ns(ts_ns);

		causality::v1::Identity eid;
		eid.set_kind("cuda_event_record");
		eid.set_opaque_id(std::to_string(event_handle));
		eid.set_generation(binding.record_generation);
		eid.set_scope(cfg_.host_id);
		*ev.mutable_actor() = eid;
		*ev.add_resources() = eid;

		auto* sync = ev.mutable_synchronization();
		sync->set_action(causality::v1::Synchronization::CUDA_EVENT_COMPLETE);
		sync->set_outcome(causality::v1::SATISFIED);
		sync->set_matched_operation(std::format("ev{}:g{}", event_handle, binding.record_generation));
		(void)sink_->emit(std::move(ev));
	}
	return binding;
}

causality::Status CudaSemanticsSource::record_stream_wait_event(const StreamKey& waiter_stream, uint64_t event_handle,
                                                                uint64_t ts_ns) {
	if (!running_.load(std::memory_order_acquire) || !sink_) {
		return causality::Status::Unavailable("cuda semantics source not running");
	}
	EventRecordBinding visible;
	{
		std::lock_guard lock(mu_);
		auto it = event_records_.find(event_handle);
		if (it != event_records_.end()) {
			visible = it->second;
		}
	}

	causality::v1::Event ev;
	ev.mutable_id()->set_source_instance(std::format("{}-cuda", cfg_.host_id));
	ev.set_schema_version(1);
	ev.set_host_id(cfg_.host_id);
	ev.set_job_id(cfg_.job_id);
	ev.set_provider("etrace-cuda");
	ev.mutable_stamp()->set_domain("cuda");
	ev.mutable_stamp()->set_raw_ns(ts_ns);

	*ev.mutable_actor() = stream_identity(waiter_stream);
	causality::v1::Identity eid;
	eid.set_kind("cuda_event_record");
	eid.set_opaque_id(std::to_string(event_handle));
	eid.set_generation(visible.record_generation);
	eid.set_scope(cfg_.host_id);
	eid.set_partial(visible.record_generation == 0);
	*ev.add_resources() = eid;

	auto* sync = ev.mutable_synchronization();
	sync->set_action(causality::v1::Synchronization::CUDA_EVENT_GATE);
	sync->set_outcome(causality::v1::SATISFIED);
	sync->set_matched_operation(std::format("ev{}:g{}", event_handle, visible.record_generation));
	return sink_->emit(std::move(ev));
}

causality::Status CudaSemanticsSource::record_event_synchronize(uint32_t tgid, uint32_t tid, uint64_t event_handle,
                                                                uint64_t begin_ns, uint64_t end_ns) {
	if (!running_.load(std::memory_order_acquire) || !sink_) {
		return causality::Status::Unavailable("cuda semantics source not running");
	}
	EventRecordBinding visible;
	{
		std::lock_guard lock(mu_);
		auto it = event_records_.find(event_handle);
		if (it != event_records_.end()) {
			visible = it->second;
		}
	}

	causality::v1::Event ev;
	ev.mutable_id()->set_source_instance(std::format("{}-cuda", cfg_.host_id));
	ev.set_schema_version(1);
	ev.set_host_id(cfg_.host_id);
	ev.set_job_id(cfg_.job_id);
	ev.set_provider("etrace-cuda");
	ev.mutable_stamp()->set_domain("monotonic");
	ev.mutable_stamp()->set_raw_ns(begin_ns);

	auto* actor = ev.mutable_actor();
	actor->set_kind("thread");
	actor->set_opaque_id(std::format("{}:{}", tgid, tid));
	actor->set_generation(1);
	actor->set_scope(cfg_.host_id);

	causality::v1::Identity eid;
	eid.set_kind("cuda_event_record");
	eid.set_opaque_id(std::to_string(event_handle));
	eid.set_generation(visible.record_generation);
	eid.set_scope(cfg_.host_id);
	eid.set_partial(visible.record_generation == 0);
	*ev.add_resources() = eid;

	auto* wait = ev.mutable_wait();
	wait->set_wait_id(std::format("ev{}:g{}", event_handle, visible.record_generation));
	wait->set_mode(causality::v1::ALL);
	*wait->add_prerequisites() = eid;
	wait->set_outcome(causality::v1::SATISFIED);
	wait->mutable_end()->set_domain("monotonic");
	wait->mutable_end()->set_raw_ns(end_ns);
	wait->set_completion_relation(causality::v1::CUDA_EVENT_RECORD);
	return sink_->emit(std::move(ev));
}

std::vector<uint64_t> CudaSemanticsSource::legacy_barrier_targets(uint64_t context_id) const {
	std::lock_guard lock(mu_);
	std::vector<uint64_t> out;
	for (const auto& [handle, sk] : known_streams_) {
		if (sk.context_id == context_id && sk.kind == StreamKind::blocking) {
			out.push_back(handle);
		}
	}
	return out;
}

}  // namespace etrace::agent::gpu
