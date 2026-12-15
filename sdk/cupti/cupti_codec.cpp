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
			if (e.externalKind != CUPTI_EXTERNAL_CORRELATION_KIND_CUSTOM2)
				return {};
			r.correlation = e.correlationId;
			r.external = e.externalId;
			break;
		}
		case CUPTI_ACTIVITY_KIND_DRIVER:
		case CUPTI_ACTIVITY_KIND_RUNTIME: {
			const auto& api = *static_cast<const CUpti_ActivityAPI*>(activity);
			r.pid = api.processId;
			r.tid = api.threadId;
			r.correlation = api.correlationId;
			r.status = api.returnValue;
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

void CuptiCodec::operator()(Publisher& out, const ActivityRecord& r) {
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
		if (correlations_.size() >= 65536) {
			correlations_.clear();
			out.gap(1, "cupti_external_capacity");
		}
		if (r.correlation && r.external)
			correlations_[r.correlation] = r.external;
		return;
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
	auto stream = identity("cuda_stream", std::format("{}:{}:{}", out.instance(), r.context, r.stream),
	                       r.context && r.stream != CUPTI_SYNCHRONIZATION_INVALID_VALUE ? 1 : 0, out.host());
	auto command = identity("cuda_command", std::format("{}:{}", out.instance(), r.correlation),
	                        r.correlation ? 1 : 0, out.host());
	Json fact;
	auto& resources = fact["resources"];
	bool sync = r.kind == CUPTI_ACTIVITY_KIND_SYNCHRONIZATION;
	bool completed = r.kind == CUPTI_ACTIVITY_KIND_CUDA_EVENT;
	if (completed || (sync && (r.sync == CUPTI_ACTIVITY_SYNCHRONIZATION_TYPE_EVENT_SYNCHRONIZE ||
	                           r.sync == CUPTI_ACTIVITY_SYNCHRONIZATION_TYPE_STREAM_WAIT_EVENT))) {
		auto generation = r.event_sync_id;
		if (!r.context || generation == CUPTI_SYNCHRONIZATION_INVALID_VALUE || generation == UINT64_MAX ||
		    r.event == CUPTI_SYNCHRONIZATION_INVALID_VALUE)
			generation = 0;
		auto id = identity("cuda_event_record", std::format("{}:{}:{}", out.instance(), r.context, r.event),
		                   generation, out.host());
		resources.push_back(id);
		if (completed) {
			fact["actor"] = stream;
			fact["synchronization"] = {{"action", "CUDA_EVENT_COMPLETE"}, {"outcome", "SATISFIED"}};
			out.send(std::move(fact), r.start);
			return;
		}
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
	}
	bool api = r.kind == CUPTI_ACTIVITY_KIND_DRIVER || r.kind == CUPTI_ACTIVITY_KIND_RUNTIME;
	resources.push_back(command);
	auto& activity = fact["activity"];
	activity["correlation_id"] = r.correlation;
	activity["end"] = out.stamp(r.end);
	if (api) {
		activity["activity_kind"] = r.status ? "cuda_api_error" : "cuda_api";
		fact["actor"] = out.thread(r.pid, r.tid);
	} else {
		fact["actor"] = stream;
		resources.push_back(stream);
		if (sync) {
			activity["activity_kind"] = r.status ? "cuda_sync_error" : "cuda_sync";
		} else {
			activity["activity_kind"] =
			        r.kind == CUPTI_ACTIVITY_KIND_GRAPH_TRACE
			                ? "cuda_graph"
			                : (r.kind == CUPTI_ACTIVITY_KIND_MEMCPY ? "cuda_memcpy" : "cuda_kernel");
			if (r.graph && r.correlation)
				activity["launch_instance"] = r.correlation;
			if (auto it = devices_.find(r.device); it != devices_.end())
				resources.push_back(identity("gpu", it->second, 1, out.host()));
			if (auto it = correlations_.find(r.correlation); it != correlations_.end())
				resources.push_back(
				        identity("cuda_external", std::to_string(it->second), 1, out.host()));
		}
	}
	out.send(std::move(fact), r.start);
}
}  // namespace etrace::sdk
