#include "agent/source/gpu/cuda_semantics.h"

#include <format>
#include <random>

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
	std::lock_guard lock(mu_);
	if (sink_)
		return causality::Status::Conflict("CUDA source already started");
	std::random_device rng;
	instance_ = std::format("cuda-{:08x}{:08x}{:08x}{:08x}", rng(), rng(), rng(), rng());
	cfg_ = cfg;
	token_ = 0;
	contexts_.clear();
	streams_.clear();
	records_.clear();
	policy_epoch_.store(0);
	sink_ = &sink;
	running_.store(true, std::memory_order_release);
	return causality::Status::Ok();
}

causality::Status CudaSemanticsSource::reconfigure(const causality::ProbePolicy& policy) {
	policy_epoch_.store(policy.policy_epoch, std::memory_order_relaxed);
	return causality::Status::Ok();
}

void CudaSemanticsSource::stop() noexcept {
	std::unique_lock lock(mu_);
	running_.store(false, std::memory_order_release);
	idle_.wait(lock, [this] { return inflight_ == 0; });
	sink_ = nullptr;
}

using causality::Status;
namespace v1 = causality::v1;
namespace {
constexpr size_t max_resources = 16384;
constexpr size_t max_history = 32;

void stamp(v1::ClockStamp* stamp, uint64_t ns) {
	stamp->set_domain("monotonic");
	stamp->set_raw_ns(ns);
}
}  // namespace

Status CudaSemanticsSource::track_stream(const StreamKey& stream, StreamState*& state) {
	auto owner = stream.kind == StreamKind::ptds ? stream.thread_tid : 0;
	if (!stream.context_id || !stream.generation || !stream.context_generation ||
	    (stream.kind == StreamKind::ptds && !owner))
		return Status::Invalid("incomplete stream identity");
	if (contexts_.size() >= max_resources && !contexts_.contains(stream.context_id))
		return Status::BudgetExhausted("context capacity");
	auto& context =
	        contexts_.try_emplace(stream.context_id, ContextState{stream.context_generation, true}).first->second;
	if (context.generation > stream.context_generation ||
	    (!context.active && context.generation == stream.context_generation))
		return Status::Conflict("retired CUDA context");
	if (context.generation < stream.context_generation) {
		retire_context(stream.context_id);
		context = {stream.context_generation, true};
	}
	StreamSlot slot{stream.context_id, stream.stream_handle, owner};
	auto it = streams_.find(slot);
	if (it == streams_.end()) {
		if (streams_.size() >= max_resources)
			return Status::BudgetExhausted("stream capacity");
		it = streams_.emplace(slot, StreamState{stream, ++token_, 0}).first;
	}
	auto& previous = it->second;
	if (owner && previous.key.thread_start_ns != stream.thread_start_ns) {
		if (stream.thread_start_ns < previous.key.thread_start_ns)
			return Status::Conflict("retired PTDS owner");
		previous = {stream, ++token_, 0};
	}
	if (stream.generation < previous.key.generation ||
	    (stream.generation == previous.key.generation && (!previous.active || stream.kind != previous.key.kind)))
		return Status::Conflict("ambiguous stream generation");
	if (stream.generation > previous.key.generation)
		previous = {stream, ++token_, 0};
	state = &previous;
	return {};
}

v1::Identity CudaSemanticsSource::stream_identity(const StreamState& stream) const {
	v1::Identity id;
	id.set_kind("cuda_stream");
	id.set_opaque_id(std::format("{}:s{}", instance_, stream.token));
	id.set_generation(stream.key.generation);
	id.set_partial(stream.key.kind == StreamKind::ptds && !stream.key.thread_start_ns);
	id.set_scope(cfg_.host_id);
	return id;
}

v1::Identity CudaSemanticsSource::event_identity(const EventRecordBinding& binding) const {
	v1::Identity id;
	id.set_kind("cuda_event_record");
	id.set_opaque_id(std::format("{}:e{}", instance_, binding.token));
	id.set_generation(binding.record_generation);
	id.set_scope(cfg_.host_id);
	id.set_partial(!binding.token);
	return id;
}

v1::Event CudaSemanticsSource::base_event(uint64_t ts) const {
	v1::Event ev;
	ev.mutable_id()->set_source_instance(instance_);
	ev.set_schema_version(1);
	ev.set_host_id(cfg_.host_id);
	ev.set_job_id(cfg_.job_id);
	ev.set_provider("etrace-cuda");
	ev.set_policy_epoch(policy_epoch_.load(std::memory_order_relaxed));
	stamp(ev.mutable_stamp(), ts);
	return ev;
}

Status CudaSemanticsSource::publish(std::unique_lock<std::mutex>& lock, v1::Event ev) {
	++inflight_;
	auto* sink = sink_;
	lock.unlock();
	Status status;
	try {
		status = sink->emit(std::move(ev));
	} catch (...) {
		status.code = causality::StatusCode::internal_error;
	}
	lock.lock();
	if (--inflight_ == 0)
		idle_.notify_all();
	return status;
}

Status CudaSemanticsSource::publish_gap(std::unique_lock<std::mutex>& lock, uint64_t ts, const char* reason) {
	auto ev = base_event(ts);
	auto* gap = ev.mutable_gap();
	gap->set_affected_source(instance_);
	gap->set_first_missing(1);
	gap->set_last_missing(1);
	gap->set_reason(reason);
	return publish(lock, std::move(ev));
}

void CudaSemanticsSource::retire_context(uint64_t context) {
	std::erase_if(streams_, [context](const auto& entry) { return std::get<0>(entry.first) == context; });
	std::erase_if(records_, [context](const auto& entry) { return entry.first.second == context; });
}

Status CudaSemanticsSource::destroy_context(const StreamKey& stream, uint64_t ts) {
	std::unique_lock lock(mu_);
	if (!running_)
		return Status::Unavailable("cuda source stopped");
	auto it = contexts_.find(stream.context_id);
	if (!ts || it == contexts_.end() || !it->second.active || it->second.generation != stream.context_generation)
		return Status::Conflict("unmatched CUDA context destruction");
	it->second.active = false;
	retire_context(stream.context_id);
	auto ev = base_event(ts);
	auto* lifecycle = ev.mutable_lifecycle();
	auto* id = lifecycle->mutable_resource();
	id->set_scope(cfg_.host_id);
	id->set_kind("cuda_context");
	id->set_opaque_id(std::format("{}:c{}", instance_, stream.context_id));
	id->set_generation(stream.context_generation);
	lifecycle->set_action(v1::ResourceLifecycle::DESTROY);
	return publish(lock, std::move(ev));
}

Status CudaSemanticsSource::destroy_event(const StreamKey& stream, uint64_t handle, uint64_t ts) {
	std::unique_lock lock(mu_);
	if (!running_)
		return Status::Unavailable("cuda source stopped");
	auto context = contexts_.find(stream.context_id);
	auto it = records_.find({handle, stream.context_id});
	if (context == contexts_.end() || context->second.generation != stream.context_generation ||
	    it == records_.end() || it->second.empty() || it->second.back().recorded_ns > ts)
		return Status::Conflict("unmatched CUDA event destruction");
	auto ev = base_event(ts);
	auto* lifecycle = ev.mutable_lifecycle();
	*lifecycle->mutable_resource() = event_identity(it->second.back());
	lifecycle->set_action(v1::ResourceLifecycle::DESTROY);
	records_.erase(it);
	return publish(lock, std::move(ev));
}

Status CudaSemanticsSource::destroy_stream(const StreamKey& stream, uint64_t ts_ns) {
	std::unique_lock lock(mu_);
	if (!running_)
		return Status::Unavailable("cuda source stopped");
	if (!ts_ns || stream.kind == StreamKind::legacy_default || stream.kind == StreamKind::ptds)
		return Status::Invalid("invalid stream destruction");
	auto it = streams_.find({stream.context_id, stream.stream_handle, 0});
	if (it == streams_.end() || !it->second.active || it->second.key.generation != stream.generation ||
	    it->second.key.kind != stream.kind || it->second.key.context_generation != stream.context_generation)
		return Status::Conflict("unmatched stream destruction");
	auto ev = base_event(ts_ns);
	auto* lifecycle = ev.mutable_lifecycle();
	*lifecycle->mutable_resource() = stream_identity(it->second);
	lifecycle->set_action(v1::ResourceLifecycle::DESTROY);
	it->second.active = false;
	return publish(lock, std::move(ev));
}

Status CudaSemanticsSource::record_launch(const StreamKey& stream, uint64_t correlation_id, uint64_t begin_ns,
                                          uint64_t end_ns, uint64_t graph_launch_instance) {
	std::unique_lock lock(mu_);
	if (!running_)
		return Status::Unavailable("cuda source stopped");
	if (!begin_ns || end_ns < begin_ns || !correlation_id)
		return Status::Invalid("invalid CUDA interval");
	StreamState* state;
	if (auto status = track_stream(stream, state); !status.ok())
		return status;
	auto ev = base_event(begin_ns);
	*ev.mutable_actor() = stream_identity(*state);
	*ev.add_resources() = ev.actor();
	auto* activity = ev.mutable_activity();
	activity->set_activity_kind(graph_launch_instance ? "cuda_graph" : "cuda_kernel");
	activity->set_correlation_id(correlation_id);
	stamp(activity->mutable_end(), end_ns);
	activity->set_stream_sequence(++state->sequence);
	if (graph_launch_instance)
		activity->set_launch_instance(graph_launch_instance);
	return publish(lock, std::move(ev));
}

EventRecordBinding CudaSemanticsSource::record_event(const StreamKey& stream, uint64_t event_handle, uint64_t ts_ns,
                                                     uint64_t completion_ns) {
	std::unique_lock lock(mu_);
	EventRecordBinding result;
	if (!running_)
		result.status = Status::Unavailable("cuda source stopped");
	else if (!event_handle || !ts_ns || (completion_ns && completion_ns < ts_ns))
		result.status = Status::Invalid("invalid CUDA record");
	if (!result.status.ok())
		return result;
	StreamState* state;
	result.status = track_stream(stream, state);
	if (!result.status.ok())
		return result;
	auto slot = std::pair{event_handle, stream.context_id};
	if (records_.size() >= max_resources && !records_.contains(slot)) {
		result.status = publish_gap(lock, ts_ns, "cuda_event_capacity");
		if (result.status.ok())
			result.status = Status::BudgetExhausted("CUDA event capacity");
		return result;
	}
	auto& history = records_[slot];
	if (!history.empty() && history.back().recorded_ns >= ts_ns) {
		result.status = Status::Conflict("unordered CUDA event record");
		return result;
	}
	result = {event_handle,
	          history.empty() ? 1 : history.back().record_generation + 1,
	          stream.stream_handle,
	          state->sequence,
	          stream.context_id,
	          ts_ns,
	          history.empty() ? ++token_ : history.back().token,
	          {}};
	history.push_back(result);
	const bool evicted = history.size() > max_history;
	if (evicted)
		history.pop_front();
	auto ev = base_event(completion_ns ? completion_ns : ts_ns);
	*ev.mutable_actor() = stream_identity(*state);
	*ev.add_resources() = event_identity(result);
	if (completion_ns) {
		auto* sync = ev.mutable_synchronization();
		sync->set_action(v1::Synchronization::CUDA_EVENT_COMPLETE);
		sync->set_stream_prefix(state->sequence);
		sync->set_outcome(v1::SATISFIED);
	} else {
		auto* activity = ev.mutable_activity();
		activity->set_activity_kind("cuda_event_record");
		stamp(activity->mutable_end(), ts_ns);
	}
	const auto session = evicted ? instance_ : std::string{};
	result.status = publish(lock, std::move(ev));
	if (evicted && running_ && session == instance_ && result.status.ok())
		result.status = publish_gap(lock, ts_ns, "cuda_event_history_exhausted");
	return result;
}

EventRecordBinding CudaSemanticsSource::visible_record(uint64_t context, uint64_t handle, uint64_t at) const {
	const auto it = records_.find({handle, context});
	if (it != records_.end())
		for (auto r = it->second.rbegin(); r != it->second.rend(); ++r)
			if (r->recorded_ns <= at)
				return *r;
	return {};
}

Status CudaSemanticsSource::record_stream_wait_event(const StreamKey& stream, uint64_t handle, uint64_t ts) {
	std::unique_lock lock(mu_);
	if (!running_)
		return Status::Unavailable("cuda source stopped");
	if (!ts || !handle)
		return Status::Invalid("invalid CUDA gate");
	StreamState* state;
	if (auto status = track_stream(stream, state); !status.ok())
		return status;
	auto ev = base_event(ts);
	*ev.mutable_actor() = stream_identity(*state);
	*ev.add_resources() = event_identity(visible_record(stream.context_id, handle, ts));
	auto* sync = ev.mutable_synchronization();
	sync->set_action(v1::Synchronization::CUDA_EVENT_GATE);
	sync->set_stream_prefix(state->sequence);
	sync->set_outcome(v1::SATISFIED);
	return publish(lock, std::move(ev));
}

Status CudaSemanticsSource::record_event_synchronize(uint32_t tgid, uint32_t tid, uint64_t handle, uint64_t begin,
                                                     uint64_t end, uint64_t context, uint64_t thread_start,
                                                     uint64_t context_generation) {
	std::unique_lock lock(mu_);
	if (!running_)
		return Status::Unavailable("cuda source stopped");
	if (!begin || !handle || !tgid || !tid || begin > end)
		return Status::Invalid("invalid CUDA wait");
	auto ev = base_event(begin);
	auto* actor = ev.mutable_actor();
	actor->set_kind("thread");
	actor->set_opaque_id(std::format("{}:{}", tgid, tid));
	actor->set_generation(thread_start);
	actor->set_partial(thread_start == 0);
	actor->set_scope(cfg_.host_id);
	const auto scope = contexts_.find(context);
	const auto known =
	        scope != contexts_.end() && scope->second.active && scope->second.generation == context_generation;
	auto eid = event_identity(known ? visible_record(context, handle, begin) : EventRecordBinding{});
	*ev.add_resources() = eid;
	auto* wait = ev.mutable_wait();
	wait->set_wait_id(std::format("{}:wait{}", instance_, ++token_));
	wait->set_mode(eid.partial() ? v1::OPAQUE : v1::ALL);
	if (!eid.partial())
		*wait->add_prerequisites() = eid;
	wait->set_outcome(v1::SATISFIED);
	stamp(wait->mutable_end(), end);
	wait->set_completion_relation(v1::CUDA_EVENT_RECORD);
	return publish(lock, std::move(ev));
}

std::vector<uint64_t> CudaSemanticsSource::legacy_barrier_targets(uint64_t context_id) const {
	std::lock_guard lock(mu_);
	std::vector<uint64_t> out;
	if (running_) {
		for (const auto& [slot, state] : streams_) {
			if (state.active && state.key.context_id == context_id &&
			    state.key.kind == StreamKind::blocking)
				out.push_back(state.key.stream_handle);
		}
	}
	return out;
}

}  // namespace etrace::agent::gpu
