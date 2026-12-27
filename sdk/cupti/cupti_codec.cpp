// SPDX-License-Identifier: Apache-2.0
#include "cupti_codec.h"
#include <unistd.h>
#include <cstring>
#include <format>

namespace etrace::sdk {
namespace {
template <typename T>
void device_interval(ActivityRecord& r, const T& s) noexcept {
	r.correlation = s.correlationId;
	r.context = s.contextId;
	r.stream = s.streamId;
	r.device = s.deviceId;
	r.graph = s.graphId;
	r.start = s.start;
	r.end = s.end;
}

bool is_sync_or_event_cbid(CUpti_ActivityKind kind, uint32_t cbid) noexcept {
	if (kind == CUPTI_ACTIVITY_KIND_RUNTIME) {
		switch (cbid) {
			case CUPTI_RUNTIME_TRACE_CBID_cudaEventRecord_v3020:
			case CUPTI_RUNTIME_TRACE_CBID_cudaEventRecord_ptsz_v7000:
			case CUPTI_RUNTIME_TRACE_CBID_cudaEventRecordWithFlags_v11010:
			case CUPTI_RUNTIME_TRACE_CBID_cudaEventRecordWithFlags_ptsz_v11010:
			case CUPTI_RUNTIME_TRACE_CBID_cudaStreamWaitEvent_v3020:
			case CUPTI_RUNTIME_TRACE_CBID_cudaStreamWaitEvent_ptsz_v7000:
			case CUPTI_RUNTIME_TRACE_CBID_cudaEventSynchronize_v3020:
			case CUPTI_RUNTIME_TRACE_CBID_cudaStreamSynchronize_v3020:
			case CUPTI_RUNTIME_TRACE_CBID_cudaStreamSynchronize_ptsz_v7000:
			case CUPTI_RUNTIME_TRACE_CBID_cudaDeviceSynchronize_v3020:
			case CUPTI_RUNTIME_TRACE_CBID_cudaThreadSynchronize_v3020:
			case CUPTI_RUNTIME_TRACE_CBID_cudaMemset_v3020:
			case CUPTI_RUNTIME_TRACE_CBID_cudaMemset_ptds_v7000:
			case CUPTI_RUNTIME_TRACE_CBID_cudaMemsetAsync_v3020:
			case CUPTI_RUNTIME_TRACE_CBID_cudaMemsetAsync_ptsz_v7000:
				return true;
			default:
				return false;
		}
	}
	if (kind == CUPTI_ACTIVITY_KIND_DRIVER) {
		switch (cbid) {
			case CUPTI_DRIVER_TRACE_CBID_cuEventRecord:
			case CUPTI_DRIVER_TRACE_CBID_cuEventRecord_ptsz:
			case CUPTI_DRIVER_TRACE_CBID_cuEventRecordWithFlags:
			case CUPTI_DRIVER_TRACE_CBID_cuEventRecordWithFlags_ptsz:
			case CUPTI_DRIVER_TRACE_CBID_cuStreamWaitEvent:
			case CUPTI_DRIVER_TRACE_CBID_cuStreamWaitEvent_ptsz:
			case CUPTI_DRIVER_TRACE_CBID_cuEventSynchronize:
			case CUPTI_DRIVER_TRACE_CBID_cuStreamSynchronize:
			case CUPTI_DRIVER_TRACE_CBID_cuStreamSynchronize_ptsz:
			case CUPTI_DRIVER_TRACE_CBID_cuCtxSynchronize:
			case CUPTI_DRIVER_TRACE_CBID_cuMemsetD8_v2:
			case CUPTI_DRIVER_TRACE_CBID_cuMemsetD8_v2_ptds:
			case CUPTI_DRIVER_TRACE_CBID_cuMemsetD8Async:
			case CUPTI_DRIVER_TRACE_CBID_cuMemsetD8Async_ptsz:
			case CUPTI_DRIVER_TRACE_CBID_cuMemsetD16_v2:
			case CUPTI_DRIVER_TRACE_CBID_cuMemsetD16_v2_ptds:
			case CUPTI_DRIVER_TRACE_CBID_cuMemsetD16Async:
			case CUPTI_DRIVER_TRACE_CBID_cuMemsetD16Async_ptsz:
			case CUPTI_DRIVER_TRACE_CBID_cuMemsetD32_v2:
			case CUPTI_DRIVER_TRACE_CBID_cuMemsetD32_v2_ptds:
			case CUPTI_DRIVER_TRACE_CBID_cuMemsetD32Async:
			case CUPTI_DRIVER_TRACE_CBID_cuMemsetD32Async_ptsz:
				return true;
			default:
				return false;
		}
	}
	return false;
}
}  // namespace

std::optional<ActivityRecord> decode(const void* activity) noexcept {
	ActivityRecord r;
	if (!activity)
		return {};
	std::memcpy(&r.kind, activity, sizeof(r.kind));
	switch (r.kind) {
		case CUPTI_ACTIVITY_KIND_UNIFIED_MEMORY_COUNTER: {
			const auto& u = *static_cast<const CUpti_ActivityUnifiedMemoryCounter3*>(activity);
			if (u.processId != static_cast<uint32_t>(getpid()))
				return {};
			r.device = u.srcId;
			r.start = u.start;
			r.end = u.end;
			switch (u.counterKind) {
				case CUPTI_ACTIVITY_UNIFIED_MEMORY_COUNTER_KIND_BYTES_TRANSFER_HTOD:
					r.device = u.dstId;
					r.uvm_kind = "cuda_uvm_migrate_htod";
					break;
				case CUPTI_ACTIVITY_UNIFIED_MEMORY_COUNTER_KIND_BYTES_TRANSFER_DTOH:
					r.uvm_kind = "cuda_uvm_migrate_dtoh";
					break;
				case CUPTI_ACTIVITY_UNIFIED_MEMORY_COUNTER_KIND_BYTES_TRANSFER_DTOD:
					r.uvm_kind = "cuda_uvm_migrate_dtod";
					break;
				case CUPTI_ACTIVITY_UNIFIED_MEMORY_COUNTER_KIND_GPU_PAGE_FAULT:
					r.uvm_kind = "cuda_uvm_gpu_fault";
					break;
				case CUPTI_ACTIVITY_UNIFIED_MEMORY_COUNTER_KIND_THROTTLING:
					r.uvm_kind = "cuda_uvm_throttle";
					break;
				default:
					return {};
			}
			break;
		}
		case CUPTI_ACTIVITY_KIND_DEVICE: {
			const auto& d = *static_cast<const CUpti_ActivityDevice5*>(activity);
			r.device = d.id;
			r.uuid = d.isMigEnabled ? d.migUuid : d.uuid;
			break;
		}
		case CUPTI_ACTIVITY_KIND_EXTERNAL_CORRELATION: {
			const auto& e = *static_cast<const CUpti_ActivityExternalCorrelation*>(activity);
			if (e.externalKind != CUPTI_EXTERNAL_CORRELATION_KIND_CUSTOM2 &&
			    e.externalKind != CUPTI_EXTERNAL_CORRELATION_KIND_CUSTOM1)
				return {};
			r.correlation = e.correlationId;
			r.external = e.externalId;
			r.is_nccl_external = (e.externalKind == CUPTI_EXTERNAL_CORRELATION_KIND_CUSTOM1);
			break;
		}
		case CUPTI_ACTIVITY_KIND_DRIVER:
		case CUPTI_ACTIVITY_KIND_RUNTIME: {
			const auto& api = *static_cast<const CUpti_ActivityAPI*>(activity);
			r.pid = api.processId;
			r.tid = api.threadId;
			r.correlation = api.correlationId;
			r.status = api.returnValue;
			r.cbid = api.cbid;
			r.start = api.start;
			r.end = api.end;
			break;
		}
		case CUPTI_ACTIVITY_KIND_CONCURRENT_KERNEL:
			device_interval(r, *static_cast<const KernelActivity*>(activity));
			break;
		case CUPTI_ACTIVITY_KIND_MEMCPY:
			device_interval(r, *static_cast<const CUpti_ActivityMemcpy6*>(activity));
			break;
		case CUPTI_ACTIVITY_KIND_GRAPH_TRACE:
			device_interval(r, *static_cast<const CUpti_ActivityGraphTrace2*>(activity));
			break;
		case CUPTI_ACTIVITY_KIND_CUDA_EVENT: {
			const auto& e = *static_cast<const CUpti_ActivityCudaEvent2*>(activity);
			r.event = e.eventId;
			r.event_sync_id = e.cudaEventSyncId;
			r.stream = e.streamId;
			r.context = e.contextId;
			r.correlation = e.correlationId;
			r.start = r.end = e.deviceTimestamp;
			break;
		}
		case CUPTI_ACTIVITY_KIND_SYNCHRONIZATION: {
			const auto& s = *static_cast<const CUpti_ActivitySynchronization2*>(activity);
			r.sync = s.type;
			r.event = s.cudaEventId;
			r.event_sync_id = s.cudaEventSyncId;
			r.stream = s.streamId;
			r.context = s.contextId;
			r.correlation = s.correlationId;
			r.status = s.returnValue;
			r.start = s.start;
			r.end = s.end;
			break;
		}
		default:
			return {};
	}
	return r;
}

StreamOrderTracker::StreamState* StreamOrderTracker::ensure_stream_locked(uint32_t context, uint32_t stream) noexcept {
	if (!context || stream == CUPTI_SYNCHRONIZATION_INVALID_VALUE)
		return nullptr;
	const StreamKey key{context, stream};
	auto it = streams_.find(key);
	if (it != streams_.end())
		return &it->second;
	if (streams_.size() >= kMaxStreams)
		return nullptr;
	try {
		return &streams_.emplace(key, StreamState{}).first->second;
	} catch (...) {
		return nullptr;
	}
}

void StreamOrderTracker::on_capture_begin(uint32_t context, uint32_t stream) noexcept {
	std::lock_guard lock(mu_);
	if (auto* st = ensure_stream_locked(context, stream))
		st->capturing = true;
}

void StreamOrderTracker::on_capture_end(uint32_t context, uint32_t stream) noexcept {
	std::lock_guard lock(mu_);
	if (auto* st = ensure_stream_locked(context, stream))
		st->capturing = false;
}

void StreamOrderTracker::on_stream_sync(uint32_t context, uint32_t stream) noexcept {
	std::lock_guard lock(mu_);
	if (auto* st = ensure_stream_locked(context, stream))
		st->synced_sequence = st->sequence;
}

void StreamOrderTracker::on_context_sync(uint32_t context) noexcept {
	if (!context)
		return;
	std::lock_guard lock(mu_);
	for (auto it = streams_.lower_bound({context, 0}); it != streams_.end() && it->first.first == context; ++it) {
		it->second.synced_sequence = it->second.sequence;
	}
}

uint64_t StreamOrderTracker::on_stream_destroy(uint32_t context, uint32_t stream) noexcept {
	std::lock_guard lock(mu_);
	auto* st = ensure_stream_locked(context, stream);
	if (!st)
		return 0;
	const uint64_t destroyed = st->generation;
	st->generation = destroyed + 1;
	st->sequence = 0;
	st->synced_sequence = 0;
	st->capturing = false;
	st->poisoned = false;
	return destroyed;
}

void StreamOrderTracker::record_enter_locked(uint32_t correlation, uint32_t context, uint32_t stream,
                                             bool is_graph) noexcept {
	if (!correlation || !context || stream == CUPTI_SYNCHRONIZATION_INVALID_VALUE || tickets_.contains(correlation))
		return;
	auto* st = ensure_stream_locked(context, stream);
	if (!st) {
		return;
	}
	if (st->capturing)
		return;
	try {
		while (tickets_.size() >= kMaxCorrelations && !order_.empty()) {
			tickets_.erase(order_.front());
			order_.pop_front();
		}
		const uint64_t seq = ++st->sequence;
		const bool prev_synced = (seq > 1 && !st->poisoned && st->synced_sequence >= seq - 1);
		tickets_[correlation] =
		        Ticket{context, stream, st->generation, seq, is_graph, prev_synced, false, false};
		order_.push_back(correlation);
	} catch (...) {
		st->poisoned = true;
	}
}

void StreamOrderTracker::on_enqueue_enter(uint32_t correlation, uint32_t context, uint32_t stream,
                                          bool is_graph) noexcept {
	std::lock_guard lock(mu_);
	record_enter_locked(correlation, context, stream, is_graph);
}

void StreamOrderTracker::on_enqueue_exit(uint32_t correlation, bool succeeded, uint32_t context, uint32_t stream,
                                         bool is_graph) noexcept {
	std::lock_guard lock(mu_);
	if (auto it = tickets_.find(correlation); it != tickets_.end()) {
		if (!succeeded) {
			if (auto sit = streams_.find({it->second.context, it->second.stream}); sit != streams_.end()) {
				if (sit->second.sequence == it->second.sequence)
					--sit->second.sequence;
				else
					sit->second.poisoned = true;
			}
			tickets_.erase(it);
		}
		return;
	}
	if (succeeded)
		record_enter_locked(correlation, context, stream, is_graph);
}

void StreamOrderTracker::record_marker_locked(uint32_t correlation, uint32_t context, uint32_t stream) noexcept {
	if (!correlation || !context || stream == CUPTI_SYNCHRONIZATION_INVALID_VALUE || markers_.contains(correlation))
		return;
	auto* st = ensure_stream_locked(context, stream);
	if (!st || st->capturing)
		return;
	try {
		while (markers_.size() >= kMaxCorrelations && !marker_order_.empty()) {
			markers_.erase(marker_order_.front());
			marker_order_.pop_front();
		}
		const uint64_t prefix = st->sequence;
		const bool prev_synced = (prefix > 0 && !st->poisoned && st->synced_sequence >= prefix);
		markers_[correlation] = MarkerTicket{context, stream, st->generation, prefix, prev_synced};
		marker_order_.push_back(correlation);
	} catch (...) {
		st->poisoned = true;
	}
}

void StreamOrderTracker::on_marker_enter(uint32_t correlation, uint32_t context, uint32_t stream) noexcept {
	std::lock_guard lock(mu_);
	record_marker_locked(correlation, context, stream);
}

void StreamOrderTracker::on_marker_exit(uint32_t correlation, bool succeeded, uint32_t context,
                                        uint32_t stream) noexcept {
	std::lock_guard lock(mu_);
	if (auto it = markers_.find(correlation); it != markers_.end()) {
		if (!succeeded)
			markers_.erase(it);
		return;
	}
	if (succeeded)
		record_marker_locked(correlation, context, stream);
}

bool StreamOrderTracker::has_correlation(uint32_t correlation) const noexcept {
	if (!correlation)
		return false;
	std::lock_guard lock(mu_);
	if (auto it = tickets_.find(correlation); it != tickets_.end() && !it->second.aborted)
		return true;
	return markers_.contains(correlation);
}

StreamOrderTracker::ResolvedMarker StreamOrderTracker::resolve_marker(uint32_t correlation, uint32_t context,
                                                                      uint32_t stream) const noexcept {
	std::lock_guard lock(mu_);
	uint64_t gen = (context && stream != CUPTI_SYNCHRONIZATION_INVALID_VALUE) ? 1 : 0;
	bool poisoned = false;
	if (auto sit = streams_.find({context, stream}); sit != streams_.end()) {
		gen = sit->second.generation;
		poisoned = sit->second.poisoned;
	}
	auto it = markers_.find(correlation);
	if (it == markers_.end())
		return {gen, std::nullopt, false};
	const auto& m = it->second;
	if (m.context == context && m.stream == stream)
		gen = m.generation;
	if (poisoned || m.context != context || m.stream != stream)
		return {gen, std::nullopt, false};
	return {gen, m.prefix, m.prev_synced};
}

void StreamOrderTracker::register_nccl_scope(uint64_t scope_id, const uint64_t* tokens, size_t count) noexcept {
	if (!scope_id || !tokens || !count)
		return;
	std::lock_guard lock(mu_);
	try {
		while (nccl_scopes_.size() >= kMaxCorrelations && !nccl_scope_order_.empty()) {
			nccl_scopes_.erase(nccl_scope_order_.front());
			nccl_scope_order_.pop_front();
		}
		auto& dst = nccl_scopes_[scope_id];
		if (dst.empty())
			nccl_scope_order_.push_back(scope_id);
		dst.assign(tokens, tokens + std::min<size_t>(count, 64));
	} catch (...) {
	}
}

std::vector<uint64_t> StreamOrderTracker::nccl_tokens(uint64_t scope_id) const noexcept {
	if (!scope_id)
		return {};
	std::lock_guard lock(mu_);
	auto it = nccl_scopes_.find(scope_id);
	if (it == nccl_scopes_.end())
		return {};
	try {
		return it->second;
	} catch (...) {
		return {};
	}
}

StreamOrderTracker::ResolvedOrder StreamOrderTracker::consume(uint32_t correlation, uint32_t context, uint32_t stream,
                                                              bool is_graph_activity, uint32_t node_graph_id) noexcept {
	std::lock_guard lock(mu_);
	uint64_t gen = (context && stream != CUPTI_SYNCHRONIZATION_INVALID_VALUE) ? 1 : 0;
	if (auto sit = streams_.find({context, stream}); sit != streams_.end())
		gen = sit->second.generation;
	auto it = tickets_.find(correlation);
	if (it == tickets_.end() || it->second.aborted)
		return {gen, std::nullopt, false};
	auto& t = it->second;
	if (t.context == context && t.stream == stream)
		gen = t.generation;
	if ((t.is_graph && !is_graph_activity) || (!t.is_graph && node_graph_id != 0) || t.consumed ||
	    t.context != context || t.stream != stream)
		return {gen, std::nullopt, false};
	if (auto sit = streams_.find({context, stream}); sit != streams_.end() && sit->second.poisoned)
		return {gen, std::nullopt, false};
	t.consumed = true;
	return {gen, t.sequence, t.prev_synced};
}

void CuptiCodec::emit_cuda_event(Publisher& out, const ActivityRecord& r,
                                 const StreamOrderTracker::ResolvedMarker& marker) {
	const bool valid_stream = r.context && r.stream != CUPTI_SYNCHRONIZATION_INVALID_VALUE;
	auto generation = r.event_sync_id;
	if (!r.context || generation == CUPTI_SYNCHRONIZATION_INVALID_VALUE || generation == UINT64_MAX ||
	    r.event == CUPTI_SYNCHRONIZATION_INVALID_VALUE)
		generation = 0;
	auto id = identity("cuda_event_record", std::format("{}:{}:{}", out.instance(), r.context, r.event), generation,
	                   out.host());
	auto stream = identity("cuda_stream", std::format("{}:{}:{}", out.instance(), r.context, r.stream),
	                       valid_stream ? marker.generation : 0, out.host());
	Json fact;
	auto& resources = fact["resources"];
	resources.push_back(id);
	fact["actor"] = stream;
	fact["synchronization"] = {{"action", "CUDA_EVENT_COMPLETE"}, {"outcome", "SATISFIED"}};
	if (valid_stream && marker.prefix && *marker.prefix > 0) {
		const uint64_t prefix = *marker.prefix;
		fact["synchronization"]["stream_prefix"] = prefix;
		bool drained = marker.prev_synced;
		if (!drained) {
			const auto api_it = api_starts_.find(r.correlation);
			const auto comp_it = completed_.find(StreamGenKey{r.context, r.stream, marker.generation});
			const uint64_t margin = out.clock_error_ns() * 2;
			if (api_it != api_starts_.end() && comp_it != completed_.end() &&
			    comp_it->second.sequence == prefix && comp_it->second.end_ns <= UINT64_MAX - margin &&
			    comp_it->second.end_ns + margin <= api_it->second) {
				drained = true;
			}
		}
		if (drained) {
			resources.push_back(identity("cuda_stream_drained", std::to_string(prefix), marker.generation,
			                             out.host()));
		}
	}
	if (tracker_)
		fact["point_predecessors_complete"] = true;
	out.send(std::move(fact), r.start);
}

void CuptiCodec::operator()(Publisher& out, const ActivityRecord& r) {
	if (r.stream_destroyed) {
		if (r.context && r.stream != CUPTI_SYNCHRONIZATION_INVALID_VALUE && r.stream_generation) {
			uint64_t dropped_deferred = 0;
			for (auto it = deferred_events_.lower_bound({r.context, r.stream, r.stream_generation, 0});
			     it != deferred_events_.end() && std::get<0>(it->first) == r.context &&
			     std::get<1>(it->first) == r.stream && std::get<2>(it->first) == r.stream_generation;) {
				it = deferred_events_.erase(it);
				++dropped_deferred;
			}
			if (dropped_deferred)
				out.gap(dropped_deferred, "cupti_missing_time");
		}
		if (r.start && r.start <= INT64_MAX && r.context && r.stream != CUPTI_SYNCHRONIZATION_INVALID_VALUE &&
		    r.stream_generation) {
			Json fact;
			fact["lifecycle"] = {
			        {"resource",
			         identity("cuda_stream", std::format("{}:{}:{}", out.instance(), r.context, r.stream),
			                  r.stream_generation, out.host())},
			        {"action", "DESTROY"}};
			out.send(std::move(fact), r.start);
		}
		return;
	}
	if (r.kind == CUPTI_ACTIVITY_KIND_DEVICE) {
		CUuuid empty{};
		if (devices_.size() < 1024 && std::memcmp(&r.uuid, &empty, sizeof(empty))) {
			std::string uuid;
			for (unsigned char byte : r.uuid.bytes)
				uuid += std::format("{:02x}", byte);
			devices_[r.device] = std::move(uuid);
		} else
			out.gap(1, "cupti_missing_device_uuid");
		return;
	}
	if (r.kind == CUPTI_ACTIVITY_KIND_EXTERNAL_CORRELATION) {
		auto& table = r.is_nccl_external ? nccl_correlations_ : correlations_;
		if (table.size() >= 65536) {
			table.clear();
			out.gap(1, "cupti_external_capacity");
		}
		if (r.correlation && r.external)
			table[r.correlation] = r.external;
		return;
	}
	if (r.kind == CUPTI_ACTIVITY_KIND_CUDA_EVENT && r.start == 0 && tracker_ && r.context &&
	    r.stream != CUPTI_SYNCHRONIZATION_INVALID_VALUE) {
		const auto marker = tracker_->resolve_marker(r.correlation, r.context, r.stream);
		if (marker.prefix) {
			if (*marker.prefix == 0) {
				if (auto api_it = api_starts_.find(r.correlation);
				    api_it != api_starts_.end() && api_it->second > 0 &&
				    api_it->second <= INT64_MAX) {
					ActivityRecord resolved_rec = r;
					resolved_rec.start = resolved_rec.end = api_it->second;
					emit_cuda_event(out, resolved_rec, marker);
					return;
				}
			} else {
				const StreamSeqKey skey{r.context, r.stream, marker.generation, *marker.prefix};
				if (auto sit = seq_end_times_.find(skey);
				    sit != seq_end_times_.end() && sit->second > 0 && sit->second <= INT64_MAX) {
					ActivityRecord resolved_rec = r;
					resolved_rec.start = resolved_rec.end = sit->second;
					emit_cuda_event(out, resolved_rec, marker);
					return;
				}
				if (deferred_events_.size() < 4096) {
					deferred_events_.emplace(skey, DeferredCudaEvent{r, marker});
					return;
				}
			}
		}
	}
	if (!r.start || r.end < r.start || r.end > INT64_MAX) {
		out.gap(1, "cupti_missing_time");
		return;
	}
	if (r.uvm_kind) {
		Json fact;
		fact["activity"] = {{"activity_kind", r.uvm_kind}, {"end", out.stamp(r.end)}};
		fact["actor"] = identity("cuda_session", out.instance(), 1, out.host());
		if (auto it = devices_.find(r.device); it != devices_.end())
			fact["resources"] = Json::array({identity("gpu", it->second, 1, out.host())});
		out.send(std::move(fact), r.start);
		return;
	}
	const bool valid_stream = r.context && r.stream != CUPTI_SYNCHRONIZATION_INVALID_VALUE;
	const bool is_graph_trace = r.kind == CUPTI_ACTIVITY_KIND_GRAPH_TRACE;
	const bool api = r.kind == CUPTI_ACTIVITY_KIND_DRIVER || r.kind == CUPTI_ACTIVITY_KIND_RUNTIME;
	const bool sync = r.kind == CUPTI_ACTIVITY_KIND_SYNCHRONIZATION;
	const bool completed = r.kind == CUPTI_ACTIVITY_KIND_CUDA_EVENT;
	StreamOrderTracker::ResolvedOrder resolved{valid_stream ? 1ULL : 0ULL, std::nullopt, false};
	if (tracker_ && valid_stream && !api && !sync && !completed) {
		resolved = tracker_->consume(r.correlation, r.context, r.stream, is_graph_trace, r.graph);
	}
	auto stream = identity("cuda_stream", std::format("{}:{}:{}", out.instance(), r.context, r.stream),
	                       valid_stream ? resolved.generation : 0, out.host());
	auto command = identity("cuda_command", std::format("{}:{}", out.instance(), r.correlation),
	                        r.correlation ? 1 : 0, out.host());
	Json fact;
	auto& resources = fact["resources"];
	if (completed || (sync && (r.sync == CUPTI_ACTIVITY_SYNCHRONIZATION_TYPE_EVENT_SYNCHRONIZE ||
	                           r.sync == CUPTI_ACTIVITY_SYNCHRONIZATION_TYPE_STREAM_WAIT_EVENT))) {
		auto generation = r.event_sync_id;
		if (!r.context || generation == CUPTI_SYNCHRONIZATION_INVALID_VALUE || generation == UINT64_MAX ||
		    r.event == CUPTI_SYNCHRONIZATION_INVALID_VALUE)
			generation = 0;
		auto id = identity("cuda_event_record", std::format("{}:{}:{}", out.instance(), r.context, r.event),
		                   generation, out.host());
		if (completed) {
			const auto marker = (tracker_ && valid_stream)
			                            ? tracker_->resolve_marker(r.correlation, r.context, r.stream)
			                            : StreamOrderTracker::ResolvedMarker{valid_stream ? 1ULL : 0ULL,
			                                                                 std::nullopt, false};
			emit_cuda_event(out, r, marker);
			return;
		}
		resources.push_back(id);
		if (r.sync == CUPTI_ACTIVITY_SYNCHRONIZATION_TYPE_EVENT_SYNCHRONIZE) {
			fact["wait"] = {{"mode", generation ? "ALL" : "OPAQUE"},
			                {"end", out.stamp(r.end)},
			                {"outcome", r.status ? "ERROR" : "SATISFIED"},
			                {"completion_relation", "CUDA_EVENT_RECORD"},
			                {"wait_id", std::format("{}:{}", out.instance(), r.correlation)}};
			if (generation)
				fact["wait"]["prerequisites"] = Json::array({id});
			resources.push_back(command);
			out.send(std::move(fact), r.start);
			return;
		}
		if (r.sync == CUPTI_ACTIVITY_SYNCHRONIZATION_TYPE_STREAM_WAIT_EVENT && tracker_ && valid_stream &&
		    generation != 0 && r.status == 0) {
			const auto marker = tracker_->resolve_marker(r.correlation, r.context, r.stream);
			if (marker.prefix) {
				auto gate_stream = identity("cuda_stream",
				                            std::format("{}:{}:{}", out.instance(), r.context, r.stream),
				                            marker.generation, out.host());
				fact["actor"] = gate_stream;
				resources.push_back(gate_stream);
				fact["synchronization"] = {{"action", "CUDA_EVENT_GATE"},
				                           {"outcome", "SATISFIED"},
				                           {"stream_prefix", *marker.prefix}};
				fact["point_predecessors_complete"] = true;
				out.send(std::move(fact), r.start);
				return;
			}
		}
	}
	if (api && r.status == 0 && r.correlation != 0) {
		if (tracker_ && r.cbid != 0 && !correlations_.contains(r.correlation) &&
		    !nccl_correlations_.contains(r.correlation) && !tracker_->has_correlation(r.correlation) &&
		    !is_sync_or_event_cbid(r.kind, r.cbid)) {
			return;
		}
		// Runtime calls that enter the driver share one correlationId; emit a
		// single cuda_api producer per correlationId so CUDA_SUBMISSION stays unique.
		if (api_starts_.contains(r.correlation))
			return;
		while (api_starts_.size() >= StreamOrderTracker::kMaxCorrelations && !api_ring_.empty()) {
			api_starts_.erase(api_ring_.front());
			api_ring_.pop_front();
		}
		api_starts_[r.correlation] = r.start;
		api_ring_.push_back(r.correlation);
	}
	resources.push_back(command);
	auto& activity = fact["activity"];
	activity["correlation_id"] = r.correlation;
	activity["end"] = out.stamp(r.end);
	if (api) {
		activity["activity_kind"] = r.status ? "cuda_api_error" : "cuda_api";
		if (tracker_ && r.status == 0)
			activity["predecessors_complete"] = true;
		fact["actor"] = out.thread(r.pid, r.tid);
		out.send(std::move(fact), r.start);
		return;
	}
	fact["actor"] = stream;
	resources.push_back(stream);
	if (sync) {
		activity["activity_kind"] = r.status ? "cuda_sync_error" : "cuda_sync";
		out.send(std::move(fact), r.start);
		return;
	}
	const auto nccl_it = nccl_correlations_.find(r.correlation);
	const bool is_nccl_device_op = (nccl_it != nccl_correlations_.end());
	activity["activity_kind"] =
	        is_graph_trace ? "cuda_graph"
	                       : (r.kind == CUPTI_ACTIVITY_KIND_MEMCPY
	                                  ? "cuda_memcpy"
	                                  : (is_nccl_device_op ? "cuda_nccl_kernel" : "cuda_kernel"));
	if (r.graph && r.correlation)
		activity["launch_instance"] = r.correlation;
	if (resolved.sequence) {
		const uint64_t seq = *resolved.sequence;
		activity["stream_sequence"] = seq;
		activity["predecessors_complete"] = true;
		bool drained = resolved.prev_synced;
		const StreamGenKey sg_key{r.context, r.stream, resolved.generation};
		if (!drained && seq > 1) {
			const auto api_it = api_starts_.find(r.correlation);
			const auto comp_it = completed_.find(sg_key);
			const uint64_t margin = out.clock_error_ns() * 2;
			if (api_it != api_starts_.end() && comp_it != completed_.end() &&
			    comp_it->second.sequence == seq - 1 &&
			    comp_it->second.end_ns <= UINT64_MAX - margin &&
			    comp_it->second.end_ns + margin <= api_it->second) {
				drained = true;
			}
		}
		if (drained && seq > 1) {
			resources.push_back(identity("cuda_stream_drained", std::to_string(seq - 1),
			                             resolved.generation, out.host()));
		}
		if (completed_.size() < StreamOrderTracker::kMaxStreams || completed_.contains(sg_key)) {
			completed_[sg_key] = CompletedCommand{seq, r.end};
		}
		const StreamSeqKey sseq_key{r.context, r.stream, resolved.generation, seq};
		if (!seq_end_times_.contains(sseq_key)) {
			while (seq_end_times_.size() >= StreamOrderTracker::kMaxCorrelations && !seq_end_ring_.empty()) {
				seq_end_times_.erase(seq_end_ring_.front());
				seq_end_ring_.pop_front();
			}
			seq_end_ring_.push_back(sseq_key);
		}
		seq_end_times_[sseq_key] = r.end;
	}
	if (auto it = devices_.find(r.device); it != devices_.end())
		resources.push_back(identity("gpu", it->second, 1, out.host()));
	if (auto it = correlations_.find(r.correlation); it != correlations_.end())
		resources.push_back(identity("cuda_external", std::to_string(it->second), 1, out.host()));
	if (is_nccl_device_op) {
		std::vector<uint64_t> tokens = tracker_ ? tracker_->nccl_tokens(nccl_it->second) : std::vector<uint64_t>{};
		if (tokens.empty() && nccl_it->second != 0)
			tokens.push_back(nccl_it->second);
		for (uint64_t tok : tokens) {
			if (!tok || emitted_nccl_tokens_.contains(tok))
				continue;
			while (emitted_nccl_tokens_.size() >= StreamOrderTracker::kMaxCorrelations &&
			       !emitted_nccl_ring_.empty()) {
				emitted_nccl_tokens_.erase(emitted_nccl_ring_.front());
				emitted_nccl_ring_.pop_front();
			}
			emitted_nccl_tokens_.insert(tok);
			emitted_nccl_ring_.push_back(tok);
			resources.push_back(identity("cuda_external", std::to_string(tok), 1, out.host()));
		}
	}
	out.send(std::move(fact), r.start);
	if (resolved.sequence) {
		const StreamSeqKey sseq_key{r.context, r.stream, resolved.generation, *resolved.sequence};
		auto [first, last] = deferred_events_.equal_range(sseq_key);
		for (auto it = first; it != last; ++it) {
			ActivityRecord resolved_rec = it->second.record;
			resolved_rec.start = resolved_rec.end = r.end;
			emit_cuda_event(out, resolved_rec, it->second.marker);
		}
		if (first != last)
			deferred_events_.erase(first, last);
	}
}
}  // namespace etrace::sdk
