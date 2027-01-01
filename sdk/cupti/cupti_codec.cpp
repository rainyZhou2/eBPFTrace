// SPDX-License-Identifier: Apache-2.0
#include "cupti_codec.h"
#include <unistd.h>
#include <cstdlib>
#include <cstring>
#include <format>
#include <stdexcept>
#include <string_view>

namespace etrace::sdk {
static_assert(CUPTI_SYNCHRONIZATION_INVALID_VALUE == UINT32_MAX);
bool ends_context_generation(CUpti_ActivityKind kind, uint32_t cbid) noexcept {
	if (kind == CUPTI_ACTIVITY_KIND_RUNTIME)
		return cbid == CUPTI_RUNTIME_TRACE_CBID_cudaDeviceReset_v3020;
	return kind == CUPTI_ACTIVITY_KIND_DRIVER &&
	       (cbid == CUPTI_DRIVER_TRACE_CBID_cuDevicePrimaryCtxReset ||
	        cbid == CUPTI_DRIVER_TRACE_CBID_cuDevicePrimaryCtxReset_v2 ||
	        cbid == CUPTI_DRIVER_TRACE_CBID_cuCtxDestroy || cbid == CUPTI_DRIVER_TRACE_CBID_cuCtxDestroy_v2);
}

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

std::string uuid_string(const CUuuid& uuid) {
	CUuuid empty{};
	if (!std::memcmp(&uuid, &empty, sizeof(empty)))
		return {};
	std::string value;
	for (unsigned char byte : uuid.bytes)
		value += std::format("{:02x}", byte);
	return value;
}

std::string_view copy_direction(const ActivityRecord& r) noexcept {
	if (r.kind == CUPTI_ACTIVITY_KIND_MEMCPY2)
		return "P2P";
	switch (r.copy_kind) {
		case CUPTI_ACTIVITY_MEMCPY_KIND_HTOD:
			return "H2D";
		case CUPTI_ACTIVITY_MEMCPY_KIND_DTOH:
			return "D2H";
		case CUPTI_ACTIVITY_MEMCPY_KIND_DTOD:
			return "D2D";
		default:
			return "UNKNOWN";
	}
}

void describe_copy(Publisher& out, const ActivityRecord& r, Json& activity, Json& resources) {
	activity["activity_kind"] = "cuda_memcpy";
	resources.push_back(identity("cuda_memcpy_kind", copy_direction(r), 1, out.host()));
	if (r.copy_bytes)
		resources.push_back(identity("cuda_memcpy_bytes", std::to_string(r.copy_bytes), 1, out.host()));
}

bool pending_query(const ActivityRecord& r) noexcept {
	if (r.status != CUDA_ERROR_NOT_READY)
		return false;
	if (r.kind == CUPTI_ACTIVITY_KIND_RUNTIME)
		return r.cbid == CUPTI_RUNTIME_TRACE_CBID_cudaEventQuery_v3020 ||
		       r.cbid == CUPTI_RUNTIME_TRACE_CBID_cudaStreamQuery_v3020 ||
		       r.cbid == CUPTI_RUNTIME_TRACE_CBID_cudaStreamQuery_ptsz_v7000;
	return r.kind == CUPTI_ACTIVITY_KIND_DRIVER &&
	       (r.cbid == CUPTI_DRIVER_TRACE_CBID_cuEventQuery || r.cbid == CUPTI_DRIVER_TRACE_CBID_cuStreamQuery ||
	        r.cbid == CUPTI_DRIVER_TRACE_CBID_cuStreamQuery_ptsz);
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
			r.physical_uuid = d.uuid;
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
		case CUPTI_ACTIVITY_KIND_CONTEXT: {
			const auto& c = *static_cast<const CUpti_ActivityContext3*>(activity);
			r.device = c.deviceId;
			r.context = c.contextId;
			break;
		}
		case CUPTI_ACTIVITY_KIND_MEMSET:
			device_interval(r, *static_cast<const CUpti_ActivityMemset4*>(activity));
			break;
		case CUPTI_ACTIVITY_KIND_MEMCPY2: {
			const auto& copy = *static_cast<const CUpti_ActivityMemcpyPtoP4*>(activity);
			device_interval(r, copy);
			r.copy_bytes = copy.bytes;
			r.copy_src = copy.srcDeviceId;
			r.copy_dst = copy.dstDeviceId;
			break;
		}
		case CUPTI_ACTIVITY_KIND_MEMCPY: {
			const auto& copy = *static_cast<const CUpti_ActivityMemcpy6*>(activity);
			device_interval(r, copy);
			r.copy_kind = copy.copyKind;
			r.copy_bytes = copy.bytes;
			break;
		}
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
			resources.push_back(
			        identity("cuda_stream_drained", std::to_string(prefix), marker.generation, out.host()));
		}
	}
	if (tracker_ && marker.prefix && generation)
		fact["point_predecessors_complete"] = true;
	out.send(std::move(fact), r.start);
}

CuptiCodec::CuptiCodec(std::shared_ptr<StreamOrderTracker> tracker, CuptiMode mode)
    : mode_(mode), tracker_(std::move(tracker)) {
	if (mode_ == CuptiMode::timing_v1 && (tracker_ || std::getenv("ETRACE_COVERAGE_RECEIPT")))
		throw std::invalid_argument("device timing cannot certify coverage or submission order");
}

void CuptiCodec::operator()(Publisher& out, const ActivityRecord& r) {
	// ActivityAPI lacks the reset target. The source generation ends because an ordinal cannot disambiguate reuse.
	if (generation_lost_)
		return;
	if (!r.status && ends_context_generation(r.kind, r.cbid)) {
		generation_lost_ = true;
		if (tracker_)
			tracker_->retire_observations();
		out.gap(1, "cupti_context_generation_ended");
		return;
	}
	if (tracker_) {
		if (const auto lost = tracker_->take_lost())
			out.gap(lost, "cupti_order_incomplete");
	}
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
	if (r.coverage_opened) {
		coverage_.open(out, r.start);
		return;
	}
	if (r.kind == CUPTI_ACTIVITY_KIND_DEVICE) {
		coverage_.device(out, r.device, uuid_string(r.uuid), uuid_string(r.physical_uuid));
		return;
	}
	if (r.kind == CUPTI_ACTIVITY_KIND_CONTEXT) {
		coverage_.context(out, r.device, r.context);
		return;
	}
	if (mode_ == CuptiMode::timing_v1) {
		if (!r.start || r.end < r.start || r.end > INT64_MAX) {
			out.gap(1, "cupti_missing_time");
			return;
		}
		Json fact;
		auto& resources = fact["resources"];
		resources.push_back(identity("cuda_capture_mode", "timing_v1", 1, out.host()));
		// A stream handle can be recycled. This profile observes no stream lifecycle.
		fact["actor"] = identity("cuda_timing_stream",
		                         std::format("{}:{}:{}", out.instance(), r.context, r.stream), 0, out.host());
		auto& activity = fact["activity"];
		activity["end"] = out.stamp(r.end);
		activity["correlation_id"] = r.correlation;
		if (r.kind == CUPTI_ACTIVITY_KIND_CONCURRENT_KERNEL)
			activity["activity_kind"] = "cuda_kernel";
		else if (r.kind == CUPTI_ACTIVITY_KIND_MEMSET)
			activity["activity_kind"] = "cuda_memset";
		else if (r.kind == CUPTI_ACTIVITY_KIND_MEMCPY || r.kind == CUPTI_ACTIVITY_KIND_MEMCPY2)
			describe_copy(out, r, activity, resources);
		else {
			out.gap(1, "cupti_unexpected_timing_activity");
			return;
		}
		if (!coverage_.registered(r.device))
			out.gap(1, "cupti_unmapped_device");
		coverage_.send(out, r.device, r.context, std::move(fact), r.start);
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
		if (marker.prefix && *marker.prefix > 0) {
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
	if (!r.start || r.end < r.start || r.end > INT64_MAX) {
		out.gap(1, "cupti_missing_time");
		return;
	}
	if (r.uvm_kind || r.progress) {
		Json fact;
		fact["activity"] = {{"activity_kind", r.progress ? "communication_progress" : r.uvm_kind},
		                    {"end", out.stamp(r.end)}};
		fact["actor"] = identity("cuda_session", out.instance(), 1, out.host());
		coverage_.send(out, r.device, r.context, std::move(fact), r.start);
		return;
	}
	const bool valid_stream = r.context && r.stream != CUPTI_SYNCHRONIZATION_INVALID_VALUE;
	const bool is_graph_trace = r.kind == CUPTI_ACTIVITY_KIND_GRAPH_TRACE;
	const bool api = r.kind == CUPTI_ACTIVITY_KIND_DRIVER || r.kind == CUPTI_ACTIVITY_KIND_RUNTIME;
	const bool sync = r.kind == CUPTI_ACTIVITY_KIND_SYNCHRONIZATION;
	if (r.kind == CUPTI_ACTIVITY_KIND_CUDA_EVENT) {
		const auto marker =
		        (tracker_ && valid_stream)
		                ? tracker_->resolve_marker(r.correlation, r.context, r.stream)
		                : StreamOrderTracker::ResolvedMarker{valid_stream ? 1ULL : 0ULL, std::nullopt, false};
		emit_cuda_event(out, r, marker);
		return;
	}
	StreamOrderTracker::ResolvedOrder resolved{valid_stream ? 1ULL : 0ULL, std::nullopt, false};
	if (tracker_ && valid_stream && !api && !sync) {
		resolved = tracker_->consume(r.correlation, r.context, r.stream, is_graph_trace, r.graph);
	}
	auto stream = identity("cuda_stream", std::format("{}:{}:{}", out.instance(), r.context, r.stream),
	                       valid_stream ? resolved.generation : 0, out.host());
	auto command = identity("cuda_command", std::format("{}:{}", out.instance(), r.correlation),
	                        r.correlation ? 1 : 0, out.host());
	Json fact;
	auto& resources = fact["resources"];
	if (sync && (r.sync == CUPTI_ACTIVITY_SYNCHRONIZATION_TYPE_EVENT_SYNCHRONIZE ||
	             r.sync == CUPTI_ACTIVITY_SYNCHRONIZATION_TYPE_STREAM_WAIT_EVENT)) {
		auto generation = r.event_sync_id;
		if (!r.context || r.status || generation == CUPTI_SYNCHRONIZATION_INVALID_VALUE ||
		    generation == UINT64_MAX || r.event == CUPTI_SYNCHRONIZATION_INVALID_VALUE)
			generation = 0;
		auto id = identity("cuda_event_record", std::format("{}:{}:{}", out.instance(), r.context, r.event),
		                   generation, out.host());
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
				auto gate_stream = identity(
				        "cuda_stream", std::format("{}:{}:{}", out.instance(), r.context, r.stream),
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
	const bool pending = api && pending_query(r);
	if (pending)
		resources = Json::array();
	else
		resources.push_back(command);
	auto& activity = fact["activity"];
	activity["correlation_id"] = r.correlation;
	activity["end"] = out.stamp(r.end);
	if (api) {
		const bool failed = r.status && !pending;
		activity["activity_kind"] = failed ? "cuda_api_error" : "cuda_api";
		if (failed) {
			const auto domain = r.kind == CUPTI_ACTIVITY_KIND_DRIVER ? "driver" : "runtime";
			resources.push_back(identity("cuda_api_result",
			                             std::format("{}:{}:{}", domain, r.cbid, r.status), 1, out.host()));
		}
		if (tracker_ && r.status == 0)
			activity["predecessors_complete"] = true;
		fact["actor"] = out.thread(r.pid, r.tid);
		out.send(std::move(fact), r.start);
		return;
	}
	fact["actor"] = stream;
	resources.push_back(stream);
	if (sync) {
		const bool context_sync =
		        !r.status && r.context && r.sync == CUPTI_ACTIVITY_SYNCHRONIZATION_TYPE_CONTEXT_SYNCHRONIZE;
		if (context_sync)
			resources.push_back(identity("cuda_context", std::format("{}:{}", out.instance(), r.context), 1,
			                             out.host()));
		activity["activity_kind"] = r.status ? "cuda_sync_error" : "cuda_sync";
		if (out.send(std::move(fact), r.start) && context_sync)
			coverage_.synchronized(r.context, r.end, out.sequence());
		return;
	}
	const auto nccl_it = nccl_correlations_.find(r.correlation);
	// Connection setup and the collective share CUSTOM1. Only the kernel owns the ready token.
	const bool kernel = r.kind == CUPTI_ACTIVITY_KIND_CONCURRENT_KERNEL;
	const bool peer_copy = r.kind == CUPTI_ACTIVITY_KIND_MEMCPY2;
	std::vector<uint64_t> tokens;
	if ((kernel || peer_copy) && nccl_it != nccl_correlations_.end()) {
		// CUSTOM1 stores a session-local scope ID which cannot substitute for an evicted launch token.
		if (tracker_)
			tokens = tracker_->nccl_tokens(nccl_it->second);
		if (tokens.empty() && (kernel || !coverage_.enabled()))
			out.gap(1, "cupti_nccl_scope_unavailable");
	}
	if (is_graph_trace)
		activity["activity_kind"] = "cuda_graph";
	else if (r.kind == CUPTI_ACTIVITY_KIND_MEMSET)
		activity["activity_kind"] = "cuda_memset";
	else if (r.kind == CUPTI_ACTIVITY_KIND_MEMCPY || r.kind == CUPTI_ACTIVITY_KIND_MEMCPY2) {
		describe_copy(out, r, activity, resources);
	} else
		activity["activity_kind"] = tokens.empty() ? "cuda_kernel" : "cuda_nccl_kernel";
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
			    comp_it->second.sequence == seq - 1 && comp_it->second.end_ns <= UINT64_MAX - margin &&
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
			while (seq_end_times_.size() >= StreamOrderTracker::kMaxCorrelations &&
			       !seq_end_ring_.empty()) {
				seq_end_times_.erase(seq_end_ring_.front());
				seq_end_ring_.pop_front();
			}
			seq_end_ring_.push_back(sseq_key);
		}
		seq_end_times_[sseq_key] = r.end;
	}
	if (auto it = correlations_.find(r.correlation); it != correlations_.end())
		resources.push_back(identity("cuda_external", std::to_string(it->second), 1, out.host()));
	bool measured_copy = false;
	if (peer_copy && tokens.size() == 1 && tokens[0] && r.copy_bytes && r.end > r.start && !r.graph &&
	    resolved.sequence && r.copy_src != r.copy_dst && (r.device == r.copy_src || r.device == r.copy_dst)) {
		const bool sending = r.device == r.copy_src;
		if (coverage_.peer_copy(r.device, sending ? r.copy_dst : r.copy_src, resources)) {
			activity["activity_kind"] = "communication_progress";
			resources.push_back(identity("nccl_copy_scope", std::to_string(tokens[0]), 1, out.host()));
			resources.push_back(identity(sending ? "nccl_send_bytes" : "nccl_recv_bytes",
			                             std::to_string(r.copy_bytes), 1, out.host()));
			measured_copy = true;
		}
	}
	if (kernel) {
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
	if (peer_copy && !measured_copy && coverage_.enabled())
		out.gap(1, "cupti_peer_copy_scope_incomplete");
	coverage_.send(out, r.device, r.context, std::move(fact), r.start);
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
void CuptiCodec::heartbeat(Publisher& out, uint64_t lost) {
	coverage_.heartbeat(out, lost, generation_lost_);
}
void CuptiCodec::finish(Publisher& out, uint64_t lost) {
	if (!deferred_events_.empty())
		out.gap(deferred_events_.size(), "cupti_missing_time");
	coverage_.finish(out, lost, generation_lost_);
}
}  // namespace etrace::sdk
