// SPDX-License-Identifier: Apache-2.0
#include "etrace_activity.h"

#include <dlfcn.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <new>
#include <span>
#include <thread>
#include <vector>
#include "cupti_codec.h"
#include "cupti_memset.h"

#if CUPTI_API_VERSION != 26 && CUPTI_API_VERSION != 130001
#error "Supported CUPTI ABIs: CUDA 12.8 and 13.0"
#endif

namespace {
using namespace etrace::sdk;
using Queue = AsyncPublisher<ActivityRecord, CuptiCodec>;
constexpr size_t kActivityQueueCapacity = 16384;
constexpr std::array kinds = {CUPTI_ACTIVITY_KIND_DEVICE, CUPTI_ACTIVITY_KIND_DRIVER, CUPTI_ACTIVITY_KIND_RUNTIME,
                              CUPTI_ACTIVITY_KIND_CONCURRENT_KERNEL, CUPTI_ACTIVITY_KIND_MEMCPY,
                              CUPTI_ACTIVITY_KIND_MEMSET, CUPTI_ACTIVITY_KIND_MEMCPY2, CUPTI_ACTIVITY_KIND_CONTEXT,
                              CUPTI_ACTIVITY_KIND_SYNCHRONIZATION,
#if CUPTI_API_VERSION == 130001
                              // In 12.8 SYNCHRONIZATION controls CUDA_EVENT and direct enable/disable is invalid.
                              CUPTI_ACTIVITY_KIND_CUDA_EVENT,
#endif
                              CUPTI_ACTIVITY_KIND_EXTERNAL_CORRELATION, CUPTI_ACTIVITY_KIND_GRAPH_TRACE};
constexpr std::array timing_kinds = {CUPTI_ACTIVITY_KIND_DEVICE,  CUPTI_ACTIVITY_KIND_CONCURRENT_KERNEL,
                                     CUPTI_ACTIVITY_KIND_MEMCPY,  CUPTI_ACTIVITY_KIND_MEMSET,
                                     CUPTI_ACTIVITY_KIND_MEMCPY2, CUPTI_ACTIVITY_KIND_CONTEXT};
constexpr size_t kBufferBytes = 256 * 1024;
constexpr size_t kShedBufferBytes = 4096;
constexpr size_t kMaxHeapBuffers = 64;

struct Buffer {
	std::atomic_flag busy{};
	alignas(16) std::array<uint8_t, kBufferBytes> data;
};

// The legacy CUPTI buffer ABI has no user-data argument or unregister operation.
struct Session {
	std::array<Buffer, 16> buffers{};
	std::atomic<size_t> heap_buffers{0};
	std::mutex control;
	std::atomic<std::shared_ptr<Queue>> queue;
	std::atomic<std::shared_ptr<StreamOrderTracker>> tracker;
	std::atomic<uint64_t> dropped{0};
	std::atomic<bool> invalid_device{false};
	CUpti_SubscriberHandle subscriber = nullptr;
	std::span<const CUpti_ActivityKind> enabled;
	bool registered = false;
	bool restore_buffer_zeroing = false;
	std::jthread uvm;
};
Session& session() {
	static Session state;
	return state;
}

uint8_t* allocate_buffer(size_t bytes) noexcept {
	auto* data = static_cast<uint8_t*>(::operator new[](bytes, std::align_val_t{16}, std::nothrow));
	if (data)
		std::memset(data, 0, bytes);
	return data;
}

// CUPTI writes an internal header into *buffer without checking for nullptr,
// so this callback must always hand back a 16-byte-aligned non-null buffer.
void CUPTIAPI request(uint8_t** buffer, size_t* size, size_t* limit) noexcept {
	*limit = 0;
	auto q = session().queue.load();
	if (q) {
		for (auto& slot : session().buffers) {
			if (!slot.busy.test_and_set(std::memory_order_acquire)) {
				*buffer = slot.data.data();
				*size = slot.data.size();
				return;
			}
		}
		size_t cur = session().heap_buffers.load(std::memory_order_relaxed);
		while (cur < kMaxHeapBuffers) {
			if (session().heap_buffers.compare_exchange_weak(cur, cur + 1, std::memory_order_acq_rel,
			                                                 std::memory_order_relaxed)) {
				if (auto* mem = allocate_buffer(kBufferBytes)) {
					*buffer = mem;
					*size = kBufferBytes;
					return;
				}
				session().heap_buffers.fetch_sub(1, std::memory_order_acq_rel);
				break;
			}
		}
		q->lose(1);
	}
	if (auto* shed = allocate_buffer(kShedBufferBytes)) {
		*buffer = shed;
		*size = kShedBufferBytes;
		*limit = 1;
		return;
	}
	for (;;) {
		for (auto& slot : session().buffers) {
			if (!slot.busy.test_and_set(std::memory_order_acquire)) {
				*buffer = slot.data.data();
				*size = kShedBufferBytes;
				*limit = 1;
				return;
			}
		}
		std::this_thread::yield();
	}
}

void CUPTIAPI complete(CUcontext context, uint32_t stream, uint8_t* buffer, size_t size, size_t valid) noexcept {
	const bool is_shed = (size == kShedBufferBytes);
	if (auto q = session().queue.load()) {
		if (valid > size) {
			q->lose(1);
		} else if (!is_shed) {
			drain_activities(*q, valid, [&](CUpti_Activity** activity) {
				return cuptiActivityGetNextRecord(buffer, valid, activity);
			});
		}
		size_t count = 0;
		if (cuptiActivityGetNumDroppedRecords(context, stream, &count) != CUPTI_SUCCESS)
			q->lose(1);
		else if (count)
			q->lose(count);
	}
	for (auto& slot : session().buffers) {
		if (slot.data.data() == buffer) {
			// CUPTI can write past validSize. Publish an entirely zeroed slot on reuse.
			slot.data.fill(0);
			slot.busy.clear(std::memory_order_release);
			return;
		}
	}
	if (buffer) {
		if (size == kBufferBytes)
			session().heap_buffers.fetch_sub(1, std::memory_order_acq_rel);
		::operator delete[](buffer, std::align_val_t{16});
	}
}
enum class CallbackAction : uint8_t {
	none = 0,
	launch,
	graph_launch,
	stream_marker,
	capture_begin,
	capture_end,
	stream_sync,
	context_sync,
	stream_destroy,
};

struct ParsedCallback {
	CallbackAction action = CallbackAction::none;
	CUstream stream = nullptr;
	uint8_t per_thread = 0;
	bool ok = false;
};

ParsedCallback parse_driver_callback(CUpti_CallbackId cbid, const CUpti_CallbackData* info) noexcept {
	ParsedCallback out;
	if (!info)
		return out;
	if (info->callbackSite == CUPTI_API_EXIT && info->functionReturnValue)
		out.ok = (*static_cast<const CUresult*>(info->functionReturnValue) == CUDA_SUCCESS);
	const void* p = info->functionParams;
	switch (cbid) {
		case CUPTI_DRIVER_TRACE_CBID_cuLaunchKernel:
		case CUPTI_DRIVER_TRACE_CBID_cuLaunchKernel_ptsz:
			out.action = CallbackAction::launch;
			out.per_thread = (cbid == CUPTI_DRIVER_TRACE_CBID_cuLaunchKernel_ptsz);
			if (p)
				out.stream = static_cast<const cuLaunchKernel_params*>(p)->hStream;
			break;
		case CUPTI_DRIVER_TRACE_CBID_cuLaunchKernelEx:
		case CUPTI_DRIVER_TRACE_CBID_cuLaunchKernelEx_ptsz:
			out.action = CallbackAction::launch;
			out.per_thread = (cbid == CUPTI_DRIVER_TRACE_CBID_cuLaunchKernelEx_ptsz);
			if (p && static_cast<const cuLaunchKernelEx_params*>(p)->config)
				out.stream = static_cast<const cuLaunchKernelEx_params*>(p)->config->hStream;
			break;
		case CUPTI_DRIVER_TRACE_CBID_cuLaunchCooperativeKernel:
		case CUPTI_DRIVER_TRACE_CBID_cuLaunchCooperativeKernel_ptsz:
			out.action = CallbackAction::launch;
			out.per_thread = (cbid == CUPTI_DRIVER_TRACE_CBID_cuLaunchCooperativeKernel_ptsz);
			if (p)
				out.stream = static_cast<const cuLaunchCooperativeKernel_params*>(p)->hStream;
			break;
		case CUPTI_DRIVER_TRACE_CBID_cuGraphLaunch:
		case CUPTI_DRIVER_TRACE_CBID_cuGraphLaunch_ptsz:
			out.action = CallbackAction::graph_launch;
			out.per_thread = (cbid == CUPTI_DRIVER_TRACE_CBID_cuGraphLaunch_ptsz);
			if (p)
				out.stream = static_cast<const cuGraphLaunch_params*>(p)->hStream;
			break;
		case CUPTI_DRIVER_TRACE_CBID_cuMemcpyPeerAsync:
		case CUPTI_DRIVER_TRACE_CBID_cuMemcpyPeerAsync_ptsz:
			out.action = CallbackAction::launch;
			out.per_thread = (cbid == CUPTI_DRIVER_TRACE_CBID_cuMemcpyPeerAsync_ptsz);
			if (p)
				out.stream = out.per_thread
				                     ? static_cast<const cuMemcpyPeerAsync_ptsz_params*>(p)->hStream
				                     : static_cast<const cuMemcpyPeerAsync_params*>(p)->hStream;
			break;
		case CUPTI_DRIVER_TRACE_CBID_cuMemcpyAsync:
		case CUPTI_DRIVER_TRACE_CBID_cuMemcpyAsync_ptsz:
			out.action = CallbackAction::launch;
			out.per_thread = (cbid == CUPTI_DRIVER_TRACE_CBID_cuMemcpyAsync_ptsz);
			if (p)
				out.stream = static_cast<const cuMemcpyAsync_params*>(p)->hStream;
			break;
		case CUPTI_DRIVER_TRACE_CBID_cuMemcpyHtoDAsync_v2:
		case CUPTI_DRIVER_TRACE_CBID_cuMemcpyHtoDAsync_v2_ptsz:
			out.action = CallbackAction::launch;
			out.per_thread = (cbid == CUPTI_DRIVER_TRACE_CBID_cuMemcpyHtoDAsync_v2_ptsz);
			if (p)
				out.stream = static_cast<const cuMemcpyHtoDAsync_v2_params*>(p)->hStream;
			break;
		case CUPTI_DRIVER_TRACE_CBID_cuMemcpyDtoHAsync_v2:
		case CUPTI_DRIVER_TRACE_CBID_cuMemcpyDtoHAsync_v2_ptsz:
			out.action = CallbackAction::launch;
			out.per_thread = (cbid == CUPTI_DRIVER_TRACE_CBID_cuMemcpyDtoHAsync_v2_ptsz);
			if (p)
				out.stream = static_cast<const cuMemcpyDtoHAsync_v2_params*>(p)->hStream;
			break;
		case CUPTI_DRIVER_TRACE_CBID_cuMemcpyDtoDAsync_v2:
		case CUPTI_DRIVER_TRACE_CBID_cuMemcpyDtoDAsync_v2_ptsz:
			out.action = CallbackAction::launch;
			out.per_thread = (cbid == CUPTI_DRIVER_TRACE_CBID_cuMemcpyDtoDAsync_v2_ptsz);
			if (p)
				out.stream = static_cast<const cuMemcpyDtoDAsync_v2_params*>(p)->hStream;
			break;
		case CUPTI_DRIVER_TRACE_CBID_cuMemcpy:
		case CUPTI_DRIVER_TRACE_CBID_cuMemcpy_v2:
		case CUPTI_DRIVER_TRACE_CBID_cuMemcpyHtoD_v2:
		case CUPTI_DRIVER_TRACE_CBID_cuMemcpyDtoH_v2:
		case CUPTI_DRIVER_TRACE_CBID_cuMemcpyDtoD_v2:
		case CUPTI_DRIVER_TRACE_CBID_cuMemcpyPeer:
			out.action = CallbackAction::launch;
			break;
		case CUPTI_DRIVER_TRACE_CBID_cuMemcpy_ptds:
		case CUPTI_DRIVER_TRACE_CBID_cuMemcpyHtoD_v2_ptds:
		case CUPTI_DRIVER_TRACE_CBID_cuMemcpyDtoH_v2_ptds:
		case CUPTI_DRIVER_TRACE_CBID_cuMemcpyDtoD_v2_ptds:
		case CUPTI_DRIVER_TRACE_CBID_cuMemcpyPeer_ptds:
			out.action = CallbackAction::launch;
			out.per_thread = 1;
			break;
		case CUPTI_DRIVER_TRACE_CBID_cuStreamBeginCapture:
		case CUPTI_DRIVER_TRACE_CBID_cuStreamBeginCapture_ptsz:
		case CUPTI_DRIVER_TRACE_CBID_cuStreamBeginCapture_v2:
		case CUPTI_DRIVER_TRACE_CBID_cuStreamBeginCapture_v2_ptsz:
			out.action = CallbackAction::capture_begin;
			out.per_thread = (cbid == CUPTI_DRIVER_TRACE_CBID_cuStreamBeginCapture_ptsz ||
			                  cbid == CUPTI_DRIVER_TRACE_CBID_cuStreamBeginCapture_v2_ptsz);
			if (p)
				out.stream = static_cast<const cuStreamDestroy_v2_params*>(p)->hStream;
			break;
		case CUPTI_DRIVER_TRACE_CBID_cuStreamEndCapture:
		case CUPTI_DRIVER_TRACE_CBID_cuStreamEndCapture_ptsz:
			out.action = CallbackAction::capture_end;
			out.per_thread = (cbid == CUPTI_DRIVER_TRACE_CBID_cuStreamEndCapture_ptsz);
			if (p)
				out.stream = static_cast<const cuStreamDestroy_v2_params*>(p)->hStream;
			break;
		case CUPTI_DRIVER_TRACE_CBID_cuStreamSynchronize:
		case CUPTI_DRIVER_TRACE_CBID_cuStreamSynchronize_ptsz:
			out.action = CallbackAction::stream_sync;
			out.per_thread = (cbid == CUPTI_DRIVER_TRACE_CBID_cuStreamSynchronize_ptsz);
			if (p)
				out.stream = static_cast<const cuStreamDestroy_v2_params*>(p)->hStream;
			break;
		case CUPTI_DRIVER_TRACE_CBID_cuCtxSynchronize:
			out.action = CallbackAction::context_sync;
			break;
		case CUPTI_DRIVER_TRACE_CBID_cuEventRecord:
		case CUPTI_DRIVER_TRACE_CBID_cuEventRecord_ptsz:
			out.action = CallbackAction::stream_marker;
			out.per_thread = (cbid == CUPTI_DRIVER_TRACE_CBID_cuEventRecord_ptsz);
			if (p)
				out.stream = static_cast<const cuEventRecord_params*>(p)->hStream;
			break;
		case CUPTI_DRIVER_TRACE_CBID_cuEventRecordWithFlags:
		case CUPTI_DRIVER_TRACE_CBID_cuEventRecordWithFlags_ptsz:
			out.action = CallbackAction::stream_marker;
			out.per_thread = (cbid == CUPTI_DRIVER_TRACE_CBID_cuEventRecordWithFlags_ptsz);
			if (p)
				out.stream = static_cast<const cuEventRecordWithFlags_params*>(p)->hStream;
			break;
		case CUPTI_DRIVER_TRACE_CBID_cuStreamWaitEvent:
		case CUPTI_DRIVER_TRACE_CBID_cuStreamWaitEvent_ptsz:
			out.action = CallbackAction::stream_marker;
			out.per_thread = (cbid == CUPTI_DRIVER_TRACE_CBID_cuStreamWaitEvent_ptsz);
			if (p)
				out.stream = static_cast<const cuStreamWaitEvent_params*>(p)->hStream;
			break;
		case CUPTI_DRIVER_TRACE_CBID_cuStreamDestroy:
		case CUPTI_DRIVER_TRACE_CBID_cuStreamDestroy_v2:
			out.action = CallbackAction::stream_destroy;
			if (p)
				out.stream = static_cast<const cuStreamDestroy_v2_params*>(p)->hStream;
			break;
		default:
			break;
	}
	return out;
}

ParsedCallback parse_runtime_callback(CUpti_CallbackId cbid, const CUpti_CallbackData* info) noexcept {
	ParsedCallback out;
	if (!info)
		return out;
	if (info->callbackSite == CUPTI_API_EXIT && info->functionReturnValue)
		out.ok = (*static_cast<const cudaError_t*>(info->functionReturnValue) == cudaSuccess);
	const void* p = info->functionParams;
	switch (cbid) {
		case CUPTI_RUNTIME_TRACE_CBID_cudaLaunchKernel_v7000:
		case CUPTI_RUNTIME_TRACE_CBID_cudaLaunchKernel_ptsz_v7000:
			out.action = CallbackAction::launch;
			out.per_thread = (cbid == CUPTI_RUNTIME_TRACE_CBID_cudaLaunchKernel_ptsz_v7000);
			if (p)
				out.stream = static_cast<CUstream>(
				        static_cast<const cudaLaunchKernel_v7000_params*>(p)->stream);
			break;
		case CUPTI_RUNTIME_TRACE_CBID_cudaLaunchKernelExC_v11060:
		case CUPTI_RUNTIME_TRACE_CBID_cudaLaunchKernelExC_ptsz_v11060:
			out.action = CallbackAction::launch;
			out.per_thread = (cbid == CUPTI_RUNTIME_TRACE_CBID_cudaLaunchKernelExC_ptsz_v11060);
			if (p && static_cast<const cudaLaunchKernelExC_v11060_params*>(p)->config)
				out.stream = static_cast<CUstream>(
				        static_cast<const cudaLaunchKernelExC_v11060_params*>(p)->config->stream);
			break;
		case CUPTI_RUNTIME_TRACE_CBID_cudaLaunchCooperativeKernel_v9000:
		case CUPTI_RUNTIME_TRACE_CBID_cudaLaunchCooperativeKernel_ptsz_v9000:
			out.action = CallbackAction::launch;
			out.per_thread = (cbid == CUPTI_RUNTIME_TRACE_CBID_cudaLaunchCooperativeKernel_ptsz_v9000);
			if (p)
				out.stream = static_cast<CUstream>(
				        static_cast<const cudaLaunchCooperativeKernel_v9000_params*>(p)->stream);
			break;
		case CUPTI_RUNTIME_TRACE_CBID_cudaGraphLaunch_v10000:
		case CUPTI_RUNTIME_TRACE_CBID_cudaGraphLaunch_ptsz_v10000:
			out.action = CallbackAction::graph_launch;
			out.per_thread = (cbid == CUPTI_RUNTIME_TRACE_CBID_cudaGraphLaunch_ptsz_v10000);
			if (p)
				out.stream = static_cast<CUstream>(
				        static_cast<const cudaGraphLaunch_v10000_params*>(p)->stream);
			break;
		case CUPTI_RUNTIME_TRACE_CBID_cudaMemcpyPeerAsync_v4000:
			out.action = CallbackAction::launch;
			if (p)
				out.stream = static_cast<CUstream>(
				        static_cast<const cudaMemcpyPeerAsync_v4000_params*>(p)->stream);
			break;
		case CUPTI_RUNTIME_TRACE_CBID_cudaMemcpyAsync_v3020:
		case CUPTI_RUNTIME_TRACE_CBID_cudaMemcpyAsync_ptsz_v7000:
			out.action = CallbackAction::launch;
			out.per_thread = (cbid == CUPTI_RUNTIME_TRACE_CBID_cudaMemcpyAsync_ptsz_v7000);
			if (p)
				out.stream = static_cast<CUstream>(
				        static_cast<const cudaMemcpyAsync_v3020_params*>(p)->stream);
			break;
		case CUPTI_RUNTIME_TRACE_CBID_cudaMemcpy_v3020:
		case CUPTI_RUNTIME_TRACE_CBID_cudaMemcpyPeer_v4000:
			out.action = CallbackAction::launch;
			break;
		case CUPTI_RUNTIME_TRACE_CBID_cudaMemcpy_ptds_v7000:
			out.action = CallbackAction::launch;
			out.per_thread = 1;
			break;
		case CUPTI_RUNTIME_TRACE_CBID_cudaStreamBeginCapture_v10000:
		case CUPTI_RUNTIME_TRACE_CBID_cudaStreamBeginCapture_ptsz_v10000:
		case CUPTI_RUNTIME_TRACE_CBID_cudaStreamBeginCaptureToGraph_v12030:
		case CUPTI_RUNTIME_TRACE_CBID_cudaStreamBeginCaptureToGraph_ptsz_v12030:
			out.action = CallbackAction::capture_begin;
			out.per_thread = (cbid == CUPTI_RUNTIME_TRACE_CBID_cudaStreamBeginCapture_ptsz_v10000 ||
			                  cbid == CUPTI_RUNTIME_TRACE_CBID_cudaStreamBeginCaptureToGraph_ptsz_v12030);
			if (p)
				out.stream = static_cast<CUstream>(
				        static_cast<const cudaStreamBeginCapture_v10000_params*>(p)->stream);
			break;
		case CUPTI_RUNTIME_TRACE_CBID_cudaStreamEndCapture_v10000:
		case CUPTI_RUNTIME_TRACE_CBID_cudaStreamEndCapture_ptsz_v10000:
			out.action = CallbackAction::capture_end;
			out.per_thread = (cbid == CUPTI_RUNTIME_TRACE_CBID_cudaStreamEndCapture_ptsz_v10000);
			if (p)
				out.stream = static_cast<CUstream>(
				        static_cast<const cudaStreamDestroy_v5050_params*>(p)->stream);
			break;
		case CUPTI_RUNTIME_TRACE_CBID_cudaStreamSynchronize_v3020:
		case CUPTI_RUNTIME_TRACE_CBID_cudaStreamSynchronize_ptsz_v7000:
			out.action = CallbackAction::stream_sync;
			out.per_thread = (cbid == CUPTI_RUNTIME_TRACE_CBID_cudaStreamSynchronize_ptsz_v7000);
			if (p)
				out.stream = static_cast<CUstream>(
				        static_cast<const cudaStreamDestroy_v5050_params*>(p)->stream);
			break;
		case CUPTI_RUNTIME_TRACE_CBID_cudaDeviceSynchronize_v3020:
			out.action = CallbackAction::context_sync;
			break;
		case CUPTI_RUNTIME_TRACE_CBID_cudaEventRecord_v3020:
		case CUPTI_RUNTIME_TRACE_CBID_cudaEventRecord_ptsz_v7000:
			out.action = CallbackAction::stream_marker;
			out.per_thread = (cbid == CUPTI_RUNTIME_TRACE_CBID_cudaEventRecord_ptsz_v7000);
			if (p)
				out.stream = static_cast<CUstream>(
				        static_cast<const cudaEventRecord_v3020_params*>(p)->stream);
			break;
		case CUPTI_RUNTIME_TRACE_CBID_cudaEventRecordWithFlags_v11010:
		case CUPTI_RUNTIME_TRACE_CBID_cudaEventRecordWithFlags_ptsz_v11010:
			out.action = CallbackAction::stream_marker;
			out.per_thread = (cbid == CUPTI_RUNTIME_TRACE_CBID_cudaEventRecordWithFlags_ptsz_v11010);
			if (p)
				out.stream = static_cast<CUstream>(
				        static_cast<const cudaEventRecordWithFlags_v11010_params*>(p)->stream);
			break;
		case CUPTI_RUNTIME_TRACE_CBID_cudaStreamWaitEvent_v3020:
		case CUPTI_RUNTIME_TRACE_CBID_cudaStreamWaitEvent_ptsz_v7000:
			out.action = CallbackAction::stream_marker;
			out.per_thread = (cbid == CUPTI_RUNTIME_TRACE_CBID_cudaStreamWaitEvent_ptsz_v7000);
			if (p)
				out.stream = static_cast<CUstream>(
				        static_cast<const cudaStreamWaitEvent_v3020_params*>(p)->stream);
			break;
		case CUPTI_RUNTIME_TRACE_CBID_cudaStreamDestroy_v3020:
		case CUPTI_RUNTIME_TRACE_CBID_cudaStreamDestroy_v5050:
			out.action = CallbackAction::stream_destroy;
			if (p)
				out.stream = static_cast<CUstream>(
				        static_cast<const cudaStreamDestroy_v5050_params*>(p)->stream);
			break;
		default:
			break;
	}
	return out;
}

void CUPTIAPI subscriber(void*, CUpti_CallbackDomain domain, CUpti_CallbackId cbid, const void* cbdata) noexcept {
	if (domain != CUPTI_CB_DOMAIN_DRIVER_API && domain != CUPTI_CB_DOMAIN_RUNTIME_API)
		return;
	auto tracker = session().tracker.load();
	if (!tracker || !cbdata)
		return;
	const auto* info = static_cast<const CUpti_CallbackData*>(cbdata);
	auto parsed = domain == CUPTI_CB_DOMAIN_DRIVER_API ? parse_driver_callback(cbid, info)
	                                                   : parse_runtime_callback(cbid, info);
	if (parsed.action == CallbackAction::none) {
		if (auto* fill = find_memset(domain, cbid)) {
			if (!info->functionParams) {
				if (auto q = session().queue.load())
					q->lose(1);
				return;
			}
			parsed.action = CallbackAction::launch;
			parsed.per_thread = fill->per_thread;
			parsed.stream = fill->stream(info->functionParams);
		}
	}
	if (parsed.action == CallbackAction::none) {
		const auto kind =
		        domain == CUPTI_CB_DOMAIN_DRIVER_API ? CUPTI_ACTIVITY_KIND_DRIVER : CUPTI_ACTIVITY_KIND_RUNTIME;
		if (parsed.ok && ends_context_generation(kind, cbid))
			tracker->retire_observations();
		return;
	}
	const bool entry = info->callbackSite == CUPTI_API_ENTER;
	if ((parsed.action == CallbackAction::capture_begin && parsed.ok) ||
	    (parsed.action == CallbackAction::capture_end && entry))
		return;
	// A sync uses correlationData for its prefix ticket. Never retain a handle or an ID
	// across separate API calls, since CUDA can recycle a destroyed stream immediately.
	const bool remember =
	        info->correlationData &&
	        (parsed.action == CallbackAction::launch || parsed.action == CallbackAction::graph_launch ||
	         parsed.action == CallbackAction::stream_marker || parsed.action == CallbackAction::stream_destroy);
	uint32_t stream_id = CUPTI_SYNCHRONIZATION_INVALID_VALUE;
	if (remember && !entry)
		stream_id = entry_stream(info->contextUid, *info->correlationData);
	const bool destroyed = parsed.action == CallbackAction::stream_destroy && !entry;
	if (!destroyed && parsed.action != CallbackAction::context_sync && info->context &&
	    stream_id == CUPTI_SYNCHRONIZATION_INVALID_VALUE) {
		if (cuptiGetStreamIdEx(info->context, parsed.stream, parsed.per_thread, &stream_id) != CUPTI_SUCCESS)
			stream_id = CUPTI_SYNCHRONIZATION_INVALID_VALUE;
	}
	if (remember && entry)
		*info->correlationData = stream_cookie(info->contextUid, stream_id);
	const bool is_graph = parsed.action == CallbackAction::graph_launch;
	switch (parsed.action) {
		case CallbackAction::launch:
		case CallbackAction::graph_launch:
			if (info->callbackSite == CUPTI_API_ENTER)
				tracker->on_enqueue_enter(info->correlationId, info->contextUid, stream_id, is_graph);
			else if (info->callbackSite == CUPTI_API_EXIT)
				tracker->on_enqueue_exit(info->correlationId, parsed.ok, info->contextUid, stream_id,
				                         is_graph);
			break;
		case CallbackAction::stream_marker:
			if (info->callbackSite == CUPTI_API_ENTER)
				tracker->on_marker_enter(info->correlationId, info->contextUid, stream_id);
			else if (info->callbackSite == CUPTI_API_EXIT)
				tracker->on_marker_exit(info->correlationId, parsed.ok, info->contextUid, stream_id);
			break;
		case CallbackAction::capture_begin:
			if (info->callbackSite == CUPTI_API_ENTER && stream_id != CUPTI_SYNCHRONIZATION_INVALID_VALUE)
				tracker->on_capture_begin(info->contextUid, stream_id);
			else if (info->callbackSite == CUPTI_API_EXIT && !parsed.ok &&
			         stream_id != CUPTI_SYNCHRONIZATION_INVALID_VALUE)
				tracker->on_capture_end(info->contextUid, stream_id);
			break;
		case CallbackAction::capture_end:
			if (info->callbackSite == CUPTI_API_EXIT && stream_id != CUPTI_SYNCHRONIZATION_INVALID_VALUE)
				tracker->on_capture_end(info->contextUid, stream_id);
			break;
		case CallbackAction::context_sync:
		case CallbackAction::stream_sync: {
			if (!info->correlationData) {
				if (auto q = session().queue.load())
					q->lose(1);
				break;
			}
			std::optional<uint32_t> stream;
			if (parsed.action == CallbackAction::stream_sync)
				stream = stream_id;
			if (info->callbackSite == CUPTI_API_ENTER)
				*info->correlationData = tracker->begin_sync(info->contextUid, stream);
			else if (info->callbackSite == CUPTI_API_EXIT)
				tracker->finish_sync(*info->correlationData, parsed.ok, info->contextUid, stream);
			break;
		}
		case CallbackAction::stream_destroy:
			if (info->callbackSite == CUPTI_API_EXIT && parsed.ok) {
				if (stream_id == CUPTI_SYNCHRONIZATION_INVALID_VALUE) {
					if (auto q = session().queue.load())
						q->lose(1);
					break;
				}
				const uint64_t gen = tracker->on_stream_destroy(info->contextUid, stream_id);
				if (gen) {
					if (auto q = session().queue.load()) {
						ActivityRecord destroy{};
						destroy.start = destroy.end = unix_ns();
						destroy.context = info->contextUid;
						destroy.stream = stream_id;
						destroy.stream_generation = gen;
						destroy.stream_destroyed = true;
						q->push(destroy);
					}
				}
			}
			break;
		default:
			break;
	}
}
uint64_t CUPTIAPI timestamp() noexcept {
	return unix_ns();
}

bool configure_clock() noexcept {
	// Native Linux CUPTI uses CLOCK_REALTIME. WSL and injected clients can use a different epoch.
	uint64_t native = 0;
	const auto before = unix_ns();
	if (cuptiGetTimestamp(&native) == CUPTI_SUCCESS && before <= native && native <= unix_ns())
		return true;
	return cuptiActivityRegisterTimestampCallback(timestamp) == CUPTI_SUCCESS;
}

CUptiResult set_buffer_zeroing(uint8_t client_zeroes) noexcept {
	size_t bytes = sizeof(client_zeroes);
	return cuptiActivitySetAttribute(CUPTI_ACTIVITY_ATTR_ZEROED_OUT_ACTIVITY_BUFFER, &bytes, &client_zeroes);
}

bool configure_buffers(Session& state) noexcept {
	uint8_t client_zeroes = 0;
	size_t bytes = sizeof(client_zeroes);
	if (cuptiActivityGetAttribute(CUPTI_ACTIVITY_ATTR_ZEROED_OUT_ACTIVITY_BUFFER, &bytes, &client_zeroes) !=
	            CUPTI_SUCCESS ||
	    bytes != sizeof(client_zeroes))
		return false;
	if (client_zeroes)
		return true;
	if (set_buffer_zeroing(1) != CUPTI_SUCCESS)
		return false;
	state.restore_buffer_zeroing = true;
	return true;
}

void report(bool active, const char* reason) noexcept {
	std::fprintf(stderr,
	             "{\"provider\":\"etrace-cupti\",\"abi\":%u,\"active\":%s,\"reason\":\"%s\",\"dropped\":%llu}\n",
	             static_cast<unsigned>(CUPTI_API_VERSION), active ? "true" : "false", reason,
	             static_cast<unsigned long long>(session().dropped.load()));
	if (!active && std::string_view(reason) != "session_closed") {
		try {
			Publisher("etrace-cupti").gap(1, reason);
		} catch (...) {
			++session().dropped;
		}
	}
}
int close_session(Session& state) noexcept {
	bool failed = state.invalid_device.load();
	if (state.uvm.joinable()) {
		state.uvm.request_stop();
		state.uvm.join();
	}
	while (!state.enabled.empty()) {
		const auto rc = cuptiActivityDisable(state.enabled.back());
		state.enabled = state.enabled.first(state.enabled.size() - 1);
		if (rc != CUPTI_SUCCESS && rc != CUPTI_ERROR_NOT_INITIALIZED)
			failed = true;
	}
	if (state.registered) {
		const auto rc = cuptiActivityFlushAll(CUPTI_ACTIVITY_FLAG_FLUSH_FORCED);
		if (rc != CUPTI_SUCCESS && rc != CUPTI_ERROR_NOT_INITIALIZED)
			failed = true;
	}
	if (state.restore_buffer_zeroing) {
		const auto rc = set_buffer_zeroing(0);
		if (rc != CUPTI_SUCCESS && rc != CUPTI_ERROR_NOT_INITIALIZED)
			failed = true;
		state.restore_buffer_zeroing = false;
	}
	if (state.subscriber) {
		const auto rc = cuptiUnsubscribe(state.subscriber);
		if (rc != CUPTI_SUCCESS && rc != CUPTI_ERROR_NOT_INITIALIZED)
			failed = true;
	}
	state.subscriber = nullptr;
	auto tracker = state.tracker.exchange(nullptr);
	if (auto q = state.queue.exchange(nullptr)) {
		if (tracker)
			q->lose(tracker->take_lost() + tracker->pending_syncs());
		if (failed)
			q->lose(1);
		q->finish();
		state.dropped += q->dropped();
	}
	return failed ? -1 : 0;
}
int start_session(CuptiMode mode) {
	const bool timing = mode == CuptiMode::timing_v1;
	if (timing && std::getenv("ETRACE_COVERAGE_RECEIPT"))
		return -1;
	auto& state = session();
	std::lock_guard lock(state.control);
	if (state.registered || state.queue.load())
		return -1;
	try {
		auto tracker = timing ? nullptr : std::make_shared<StreamOrderTracker>();
		auto queue = std::make_shared<Queue>("etrace-cupti", kActivityQueueCapacity, CuptiCodec(tracker, mode));
		uint32_t version = 0;
		if (cuptiGetVersion(&version) != CUPTI_SUCCESS || version != CUPTI_API_VERSION) {
			report(false, "cupti_abi_mismatch");
			return -1;
		}
		auto rc = cuptiSubscribe(&state.subscriber, subscriber, nullptr);
		if (rc != CUPTI_SUCCESS) {
			report(false, rc == CUPTI_ERROR_MULTIPLE_SUBSCRIBERS_NOT_SUPPORTED ? "profiling_conflict"
			                                                                   : "cupti_unavailable");
			state.subscriber = nullptr;
			return -1;
		}
		state.tracker.store(tracker);
		state.queue.store(queue);
		auto fail = [&](const char* why) {
			int status = close_session(state);
			report(false, status ? "cupti_cleanup_error" : why);
			return -1;
		};
		constexpr std::array driver_cbids = {
		        CUPTI_DRIVER_TRACE_CBID_cuDevicePrimaryCtxReset,
		        CUPTI_DRIVER_TRACE_CBID_cuDevicePrimaryCtxReset_v2,
		        CUPTI_DRIVER_TRACE_CBID_cuCtxDestroy,
		        CUPTI_DRIVER_TRACE_CBID_cuCtxDestroy_v2,
		        CUPTI_DRIVER_TRACE_CBID_cuLaunchKernel,
		        CUPTI_DRIVER_TRACE_CBID_cuLaunchKernel_ptsz,
		        CUPTI_DRIVER_TRACE_CBID_cuLaunchKernelEx,
		        CUPTI_DRIVER_TRACE_CBID_cuLaunchKernelEx_ptsz,
		        CUPTI_DRIVER_TRACE_CBID_cuLaunchCooperativeKernel,
		        CUPTI_DRIVER_TRACE_CBID_cuLaunchCooperativeKernel_ptsz,
		        CUPTI_DRIVER_TRACE_CBID_cuGraphLaunch,
		        CUPTI_DRIVER_TRACE_CBID_cuGraphLaunch_ptsz,
		        CUPTI_DRIVER_TRACE_CBID_cuMemcpy,
		        CUPTI_DRIVER_TRACE_CBID_cuMemcpy_ptds,
		        CUPTI_DRIVER_TRACE_CBID_cuMemcpy_v2,
		        CUPTI_DRIVER_TRACE_CBID_cuMemcpyAsync,
		        CUPTI_DRIVER_TRACE_CBID_cuMemcpyAsync_ptsz,
		        CUPTI_DRIVER_TRACE_CBID_cuMemcpyHtoD_v2,
		        CUPTI_DRIVER_TRACE_CBID_cuMemcpyHtoD_v2_ptds,
		        CUPTI_DRIVER_TRACE_CBID_cuMemcpyHtoDAsync_v2,
		        CUPTI_DRIVER_TRACE_CBID_cuMemcpyHtoDAsync_v2_ptsz,
		        CUPTI_DRIVER_TRACE_CBID_cuMemcpyDtoH_v2,
		        CUPTI_DRIVER_TRACE_CBID_cuMemcpyDtoH_v2_ptds,
		        CUPTI_DRIVER_TRACE_CBID_cuMemcpyDtoHAsync_v2,
		        CUPTI_DRIVER_TRACE_CBID_cuMemcpyDtoHAsync_v2_ptsz,
		        CUPTI_DRIVER_TRACE_CBID_cuMemcpyDtoD_v2,
		        CUPTI_DRIVER_TRACE_CBID_cuMemcpyDtoD_v2_ptds,
		        CUPTI_DRIVER_TRACE_CBID_cuMemcpyDtoDAsync_v2,
		        CUPTI_DRIVER_TRACE_CBID_cuMemcpyDtoDAsync_v2_ptsz,
		        CUPTI_DRIVER_TRACE_CBID_cuMemcpyPeerAsync,
		        CUPTI_DRIVER_TRACE_CBID_cuMemcpyPeerAsync_ptsz,
		        CUPTI_DRIVER_TRACE_CBID_cuMemcpyPeer,
		        CUPTI_DRIVER_TRACE_CBID_cuMemcpyPeer_ptds,
		        CUPTI_DRIVER_TRACE_CBID_cuStreamBeginCapture,
		        CUPTI_DRIVER_TRACE_CBID_cuStreamBeginCapture_ptsz,
		        CUPTI_DRIVER_TRACE_CBID_cuStreamBeginCapture_v2,
		        CUPTI_DRIVER_TRACE_CBID_cuStreamBeginCapture_v2_ptsz,
		        CUPTI_DRIVER_TRACE_CBID_cuStreamEndCapture,
		        CUPTI_DRIVER_TRACE_CBID_cuStreamEndCapture_ptsz,
		        CUPTI_DRIVER_TRACE_CBID_cuEventRecord,
		        CUPTI_DRIVER_TRACE_CBID_cuEventRecord_ptsz,
		        CUPTI_DRIVER_TRACE_CBID_cuEventRecordWithFlags,
		        CUPTI_DRIVER_TRACE_CBID_cuEventRecordWithFlags_ptsz,
		        CUPTI_DRIVER_TRACE_CBID_cuStreamWaitEvent,
		        CUPTI_DRIVER_TRACE_CBID_cuStreamWaitEvent_ptsz,
		        CUPTI_DRIVER_TRACE_CBID_cuStreamSynchronize,
		        CUPTI_DRIVER_TRACE_CBID_cuStreamSynchronize_ptsz,
		        CUPTI_DRIVER_TRACE_CBID_cuCtxSynchronize,
		        CUPTI_DRIVER_TRACE_CBID_cuStreamDestroy,
		        CUPTI_DRIVER_TRACE_CBID_cuStreamDestroy_v2,
		};
		constexpr std::array runtime_cbids = {
		        CUPTI_RUNTIME_TRACE_CBID_cudaDeviceReset_v3020,
		        CUPTI_RUNTIME_TRACE_CBID_cudaLaunchKernel_v7000,
		        CUPTI_RUNTIME_TRACE_CBID_cudaLaunchKernel_ptsz_v7000,
		        CUPTI_RUNTIME_TRACE_CBID_cudaLaunchKernelExC_v11060,
		        CUPTI_RUNTIME_TRACE_CBID_cudaLaunchKernelExC_ptsz_v11060,
		        CUPTI_RUNTIME_TRACE_CBID_cudaLaunchCooperativeKernel_v9000,
		        CUPTI_RUNTIME_TRACE_CBID_cudaLaunchCooperativeKernel_ptsz_v9000,
		        CUPTI_RUNTIME_TRACE_CBID_cudaGraphLaunch_v10000,
		        CUPTI_RUNTIME_TRACE_CBID_cudaGraphLaunch_ptsz_v10000,
		        CUPTI_RUNTIME_TRACE_CBID_cudaMemcpy_v3020,
		        CUPTI_RUNTIME_TRACE_CBID_cudaMemcpy_ptds_v7000,
		        CUPTI_RUNTIME_TRACE_CBID_cudaMemcpyAsync_v3020,
		        CUPTI_RUNTIME_TRACE_CBID_cudaMemcpyAsync_ptsz_v7000,
		        CUPTI_RUNTIME_TRACE_CBID_cudaMemcpyPeerAsync_v4000,
		        CUPTI_RUNTIME_TRACE_CBID_cudaMemcpyPeer_v4000,
		        CUPTI_RUNTIME_TRACE_CBID_cudaStreamBeginCapture_v10000,
		        CUPTI_RUNTIME_TRACE_CBID_cudaStreamBeginCapture_ptsz_v10000,
		        CUPTI_RUNTIME_TRACE_CBID_cudaStreamBeginCaptureToGraph_v12030,
		        CUPTI_RUNTIME_TRACE_CBID_cudaStreamBeginCaptureToGraph_ptsz_v12030,
		        CUPTI_RUNTIME_TRACE_CBID_cudaStreamEndCapture_v10000,
		        CUPTI_RUNTIME_TRACE_CBID_cudaStreamEndCapture_ptsz_v10000,
		        CUPTI_RUNTIME_TRACE_CBID_cudaEventRecord_v3020,
		        CUPTI_RUNTIME_TRACE_CBID_cudaEventRecord_ptsz_v7000,
		        CUPTI_RUNTIME_TRACE_CBID_cudaEventRecordWithFlags_v11010,
		        CUPTI_RUNTIME_TRACE_CBID_cudaEventRecordWithFlags_ptsz_v11010,
		        CUPTI_RUNTIME_TRACE_CBID_cudaStreamWaitEvent_v3020,
		        CUPTI_RUNTIME_TRACE_CBID_cudaStreamWaitEvent_ptsz_v7000,
		        CUPTI_RUNTIME_TRACE_CBID_cudaStreamSynchronize_v3020,
		        CUPTI_RUNTIME_TRACE_CBID_cudaStreamSynchronize_ptsz_v7000,
		        CUPTI_RUNTIME_TRACE_CBID_cudaDeviceSynchronize_v3020,
		        CUPTI_RUNTIME_TRACE_CBID_cudaStreamDestroy_v3020,
		        CUPTI_RUNTIME_TRACE_CBID_cudaStreamDestroy_v5050,
		};
		if (!timing) {
			for (const auto& fill : memset_callbacks()) {
				if (cuptiEnableCallback(1, state.subscriber, fill.domain, fill.id) != CUPTI_SUCCESS)
					return fail("cupti_callback_enable_error");
			}
			for (auto id : driver_cbids) {
				if (cuptiEnableCallback(1, state.subscriber, CUPTI_CB_DOMAIN_DRIVER_API, id) !=
				    CUPTI_SUCCESS)
					return fail("cupti_callback_enable_error");
			}
			for (auto id : runtime_cbids) {
				if (cuptiEnableCallback(1, state.subscriber, CUPTI_CB_DOMAIN_RUNTIME_API, id) !=
				    CUPTI_SUCCESS)
					return fail("cupti_callback_enable_error");
			}
		}
		if (!configure_buffers(state))
			return fail("cupti_buffer_setup_error");
		if (cuptiSetThreadIdType(CUPTI_ACTIVITY_THREAD_ID_TYPE_SYSTEM) != CUPTI_SUCCESS || !configure_clock() ||
		    cuptiActivityRegisterCallbacks(request, complete) != CUPTI_SUCCESS)
			return fail("cupti_registration_error");
		state.registered = true;
		if (!timing) {
#if CUPTI_API_VERSION == 130001
			if (cuptiActivityEnableCudaEventDeviceTimestamps(1) != CUPTI_SUCCESS)
				return fail("cupti_event_timing_error");
#else
			if (auto fn = reinterpret_cast<CUptiResult(CUPTIAPI*)(uint8_t)>(
			            dlsym(RTLD_DEFAULT, "cuptiActivityEnableCudaEventDeviceTimestamps"))) {
				if (fn(1) != CUPTI_SUCCESS)
					return fail("cupti_event_timing_error");
			}
#endif
		}
		if (cuptiActivityFlushPeriod(100) != CUPTI_SUCCESS)
			return fail("cupti_flush_period_error");
		const auto selected = timing ? std::span<const CUpti_ActivityKind>(timing_kinds)
		                             : std::span<const CUpti_ActivityKind>(kinds);
		for (auto kind : selected) {
			if (cuptiActivityEnable(kind) != CUPTI_SUCCESS)
				return fail("cupti_activity_enable_error");
			state.enabled = selected.first(state.enabled.size() + 1);
		}
		if (std::atexit([] { etrace_activity_stop(); }) != 0)
			return fail("cupti_shutdown_registration_error");
		if (timing) {
			report(true, "timing_v1");
			return 0;
		}
		ActivityRecord open{};
		open.coverage_opened = true;
		open.start = unix_ns();
		queue->push(open);
		report(true, "");
		return 0;
	} catch (...) {
		if (state.queue.load())
			close_session(state);
		return -1;
	}
}
}  // namespace

extern "C" int etrace_activity_start() {
	return start_session(CuptiMode::full);
}
extern "C" int etrace_activity_start_timing_v1() {
	return start_session(CuptiMode::timing_v1);
}
extern "C" int etrace_activity_enable_uvm(uint32_t seconds) {
	auto& state = session();
	std::lock_guard guard(state.control);
	auto queue = state.queue.load();
	if (!seconds || seconds > 300 || !queue || !state.tracker.load() || state.uvm.joinable())
		return -1;
	constexpr std::array counters = {CUPTI_ACTIVITY_UNIFIED_MEMORY_COUNTER_KIND_GPU_PAGE_FAULT,
	                                 CUPTI_ACTIVITY_UNIFIED_MEMORY_COUNTER_KIND_BYTES_TRANSFER_HTOD,
	                                 CUPTI_ACTIVITY_UNIFIED_MEMORY_COUNTER_KIND_BYTES_TRANSFER_DTOH,
	                                 CUPTI_ACTIVITY_UNIFIED_MEMORY_COUNTER_KIND_BYTES_TRANSFER_DTOD,
	                                 CUPTI_ACTIVITY_UNIFIED_MEMORY_COUNTER_KIND_THROTTLING};
	std::array<CUpti_ActivityUnifiedMemoryCounterConfig, counters.size()> config{};
	for (size_t i = 0; i < counters.size(); ++i) {
		config[i].kind = counters[i];
		config[i].enable = 1;
	}
	if (cuptiActivityConfigureUnifiedMemoryCounter(config.data(), config.size()) != CUPTI_SUCCESS ||
	    cuptiActivityEnable(CUPTI_ACTIVITY_KIND_UNIFIED_MEMORY_COUNTER) != CUPTI_SUCCESS) {
		queue->lose(1);
		return -1;
	}
	try {
		state.uvm = std::jthread([queue, seconds](std::stop_token stop) noexcept {
			try {
				std::mutex mu;
				std::condition_variable_any changed;
				std::unique_lock lock(mu);
				changed.wait_for(lock, stop, std::chrono::seconds(seconds), [] { return false; });
			} catch (...) {
				queue->lose(1);
			}
			if (cuptiActivityDisable(CUPTI_ACTIVITY_KIND_UNIFIED_MEMORY_COUNTER) != CUPTI_SUCCESS)
				queue->lose(1);
		});
	} catch (...) {
		if (cuptiActivityDisable(CUPTI_ACTIVITY_KIND_UNIFIED_MEMORY_COUNTER) != CUPTI_SUCCESS)
			queue->lose(1);
		queue->lose(1);
		return -1;
	}
	return 0;
}

extern "C" int etrace_activity_communication_progress(uint32_t device, uint32_t context, uint64_t begin_ns,
                                                      uint64_t end_ns) {
	auto q = session().queue.load();
	if (!q || !session().tracker.load() || !context || !begin_ns || begin_ns >= end_ns || end_ns > INT64_MAX)
		return -1;
	ActivityRecord progress{};
	progress.progress = true;
	progress.device = device;
	progress.context = context;
	progress.start = begin_ns;
	progress.end = end_ns;
	return q->push(progress) ? 0 : -1;
}

extern "C" int etrace_activity_flush() {
	auto& state = session();
	std::lock_guard lock(state.control);
	auto q = state.queue.load();
	if (!q)
		return -1;
	if (cuptiActivityFlushAll(0) == CUPTI_SUCCESS)
		return 0;
	q->lose(1);
	return -1;
}

extern "C" int etrace_activity_stop() {
	auto& state = session();
	std::lock_guard lock(state.control);
	if (!state.queue.load())
		return 0;
	int rc = close_session(state);
	report(false, state.invalid_device.load() ? "cupti_invalid_device"
	              : rc                        ? "cupti_flush_or_shutdown_error"
	                                          : "session_closed");
	return rc;
}
extern "C" uint64_t etrace_activity_dropped() {
	auto& state = session();
	auto queue = state.queue.load();
	return queue ? queue->dropped() : state.dropped.load();
}
namespace {
bool correlated(CUptiResult result, bool matches = true) noexcept {
	if (result == CUPTI_SUCCESS && matches)
		return true;
	auto& state = session();
	if (result == CUPTI_ERROR_INVALID_DEVICE)
		state.invalid_device.store(true);
	if (auto queue = state.queue.load())
		queue->lose(1);
	return false;
}
}  // namespace

extern "C" int etrace_activity_push(uint64_t id) {
	if (!id || !session().queue.load() || !session().tracker.load())
		return -1;
	return correlated(cuptiActivityPushExternalCorrelationId(CUPTI_EXTERNAL_CORRELATION_KIND_CUSTOM2, id)) ? 0 : -1;
}
extern "C" int etrace_activity_pop(uint64_t id) {
	if (!id || !session().queue.load() || !session().tracker.load())
		return -1;
	uint64_t found = 0;
	const auto result = cuptiActivityPopExternalCorrelationId(CUPTI_EXTERNAL_CORRELATION_KIND_CUSTOM2, &found);
	return correlated(result, found == id) ? 0 : -1;
}

namespace {
struct ThreadNcclScopes {
	std::vector<uint64_t> tokens;
	uint64_t pushed_scope = 0;
};
ThreadNcclScopes& thread_nccl_scopes() noexcept {
	thread_local ThreadNcclScopes state;
	return state;
}
std::atomic<uint64_t>& nccl_scope_counter() noexcept {
	static std::atomic<uint64_t> seq{1};
	return seq;
}
}  // namespace

extern "C" __attribute__((visibility("default"))) int etrace_activity_nccl_enter(uint64_t id) {
	if (!id || !session().queue.load())
		return -1;
	auto tracker = session().tracker.load();
	if (!tracker)
		return -1;
	auto& tl = thread_nccl_scopes();
	if (tl.tokens.size() >= 64)
		return -1;
	try {
		tl.tokens.push_back(id);
	} catch (...) {
		return -1;
	}
	if (tl.pushed_scope != 0) {
		uint64_t popped = 0;
		const auto result =
		        cuptiActivityPopExternalCorrelationId(CUPTI_EXTERNAL_CORRELATION_KIND_CUSTOM1, &popped);
		if (!correlated(result, popped == tl.pushed_scope)) {
			tl.tokens.clear();
			tl.pushed_scope = 0;
			return -1;
		}
		tl.pushed_scope = 0;
	}
	const uint64_t scope = nccl_scope_counter().fetch_add(1, std::memory_order_relaxed);
	tracker->register_nccl_scope(scope, tl.tokens.data(), tl.tokens.size());
	if (!correlated(cuptiActivityPushExternalCorrelationId(CUPTI_EXTERNAL_CORRELATION_KIND_CUSTOM1, scope))) {
		tl.tokens.pop_back();
		return -1;
	}
	tl.pushed_scope = scope;
	return 0;
}

extern "C" __attribute__((visibility("default"))) int etrace_activity_nccl_exit(uint64_t id) {
	if (!id)
		return -1;
	auto& tl = thread_nccl_scopes();
	const auto it = std::find(tl.tokens.begin(), tl.tokens.end(), id);
	if (it == tl.tokens.end())
		return -1;
	tl.tokens.erase(it);
	if (tl.pushed_scope != 0) {
		uint64_t popped = 0;
		const auto result =
		        cuptiActivityPopExternalCorrelationId(CUPTI_EXTERNAL_CORRELATION_KIND_CUSTOM1, &popped);
		if (!correlated(result, popped == tl.pushed_scope)) {
			tl.tokens.clear();
			tl.pushed_scope = 0;
			return -1;
		}
		tl.pushed_scope = 0;
	}
	if (!tl.tokens.empty() && session().queue.load()) {
		if (auto tracker = session().tracker.load()) {
			const uint64_t scope = nccl_scope_counter().fetch_add(1, std::memory_order_relaxed);
			tracker->register_nccl_scope(scope, tl.tokens.data(), tl.tokens.size());
			if (!correlated(cuptiActivityPushExternalCorrelationId(CUPTI_EXTERNAL_CORRELATION_KIND_CUSTOM1,
			                                                       scope)))
				return -1;
			tl.pushed_scope = scope;
		}
	}
	return 0;
}

extern "C" __attribute__((visibility("default"))) int etrace_activity_current_device_uuid(char out_hex33[33]) {
	if (!out_hex33)
		return -1;
	out_hex33[0] = '\0';
	using CuCtxGetDeviceFn = CUresult (*)(CUdevice*);
	using CuDeviceGetUuidFn = CUresult (*)(CUuuid*, CUdevice);
	void* cuda_lib = dlopen("libcuda.so.1", RTLD_LAZY | RTLD_NOLOAD);
	void* scope = cuda_lib ? cuda_lib : RTLD_DEFAULT;
	auto get_dev = reinterpret_cast<CuCtxGetDeviceFn>(dlsym(scope, "cuCtxGetDevice"));
	void* uuid_sym = dlsym(scope, "cuDeviceGetUuid_v2");
	if (!uuid_sym)
		uuid_sym = dlsym(scope, "cuDeviceGetUuid");
	auto get_uuid = reinterpret_cast<CuDeviceGetUuidFn>(uuid_sym);
	if (cuda_lib)
		dlclose(cuda_lib);
	if (!get_dev || !get_uuid)
		return -1;
	CUdevice dev = 0;
	CUuuid uuid{};
	CUuuid empty{};
	if (get_dev(&dev) != CUDA_SUCCESS || get_uuid(&uuid, dev) != CUDA_SUCCESS ||
	    std::memcmp(&uuid, &empty, sizeof(empty)) == 0)
		return -1;
	static constexpr char kHex[] = "0123456789abcdef";
	for (size_t i = 0; i < 16; ++i) {
		const auto b = static_cast<unsigned char>(uuid.bytes[i]);
		out_hex33[i * 2] = kHex[b >> 4];
		out_hex33[i * 2 + 1] = kHex[b & 0x0f];
	}
	out_hex33[32] = '\0';
	return 0;
}

extern "C" uint64_t etrace_activity_submission_begin() {
	auto tracker = session().tracker.load();
	return tracker && session().queue.load() ? tracker->begin_observation() : 0;
}

extern "C" int etrace_activity_submission_end(uint64_t token, etrace_submission_scope* scope) {
	auto tracker = session().tracker.load();
	auto queue = session().queue.load();
	if (!tracker || !token)
		return -1;
	const auto submission = tracker->end_observation(token);
	if (!scope || !queue || queue->instance().size() != 32)
		return -1;
	*scope = {};
	if (!submission)
		return 1;
	using Current = CUresult (*)(CUcontext*);
	auto* library = dlopen("libcuda.so.1", RTLD_LAZY | RTLD_NOLOAD);
	if (!library)
		return -1;
	auto current = reinterpret_cast<Current>(dlsym(library, "cuCtxGetCurrent"));
	CUcontext context = nullptr;
	const bool matched = current && current(&context) == CUDA_SUCCESS && context &&
	                     cuptiGetContextId(context, &scope->context) == CUPTI_SUCCESS &&
	                     scope->context == submission->context &&
	                     etrace_activity_current_device_uuid(scope->device_uuid) == 0;
	dlclose(library);
	if (!matched)
		return -1;
	scope->stream = submission->stream;
	scope->generation = submission->generation;
	std::memcpy(scope->session, queue->instance().c_str(), sizeof(scope->session));
	return 0;
}

extern "C" int InitializeInjection() {
	return etrace_activity_start() == 0 ? 1 : 0;
}
