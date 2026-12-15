// SPDX-License-Identifier: Apache-2.0
#include "etrace_activity.h"

#include <array>
#include <chrono>
#include <cstdio>
#include <memory>
#include "cupti_codec.h"

#if CUPTI_API_VERSION != 26 && CUPTI_API_VERSION != 130001
#error "Supported CUPTI ABIs: CUDA 12.8 and 13.0"
#endif

namespace {
using namespace etrace::sdk;
using Queue = AsyncPublisher<ActivityRecord, CuptiCodec>;
constexpr size_t kActivityQueueCapacity = 16384;
constexpr std::array kinds = {CUPTI_ACTIVITY_KIND_DEVICE, CUPTI_ACTIVITY_KIND_DRIVER, CUPTI_ACTIVITY_KIND_RUNTIME,
                              CUPTI_ACTIVITY_KIND_CONCURRENT_KERNEL, CUPTI_ACTIVITY_KIND_MEMCPY,
                              CUPTI_ACTIVITY_KIND_SYNCHRONIZATION,
#if CUPTI_API_VERSION == 130001
                              // In 12.8 SYNCHRONIZATION controls CUDA_EVENT and direct enable/disable is invalid.
                              CUPTI_ACTIVITY_KIND_CUDA_EVENT,
#endif
                              CUPTI_ACTIVITY_KIND_EXTERNAL_CORRELATION, CUPTI_ACTIVITY_KIND_GRAPH_TRACE};
struct Buffer {
	std::atomic_flag busy{};
	alignas(16) std::array<uint8_t, 256 * 1024> data;
};

// The legacy CUPTI buffer ABI has no user-data argument or unregister operation.
struct Session {
	std::array<Buffer, 16> buffers{};
	std::mutex control;
	std::atomic<std::shared_ptr<Queue>> queue;
	std::atomic<uint64_t> dropped{0};
	CUpti_SubscriberHandle subscriber = nullptr;
	size_t enabled = 0;
	bool registered = false;
	std::jthread uvm;
};
Session& session() {
	static Session state;
	return state;
}

void CUPTIAPI request(uint8_t** buffer, size_t* size, size_t* limit) noexcept {
	*buffer = nullptr;
	*limit = *size = 0;
	if (auto q = session().queue.load()) {
		for (auto& slot : session().buffers) {
			if (!slot.busy.test_and_set()) {
				*buffer = slot.data.data();
				*size = slot.data.size();
				return;
			}
		}
		q->lose(1);
	}
}

void CUPTIAPI complete(CUcontext context, uint32_t stream, uint8_t* buffer, size_t size, size_t valid) noexcept {
	if (auto q = session().queue.load()) {
		CUpti_Activity* activity = nullptr;
		if (valid > size)
			q->lose(1);
		else
			while (valid) {
				auto rc = cuptiActivityGetNextRecord(buffer, valid, &activity);
				if (rc == CUPTI_ERROR_MAX_LIMIT_REACHED)
					break;
				if (rc != CUPTI_SUCCESS || !activity) {
					q->lose(1);
					break;
				}
				if (auto r = decode(activity))
					q->push(*r);
			}
		size_t count = 0;
		if (cuptiActivityGetNumDroppedRecords(context, stream, &count) != CUPTI_SUCCESS)
			q->lose(1);
		else if (count)
			q->lose(count);
	}
	for (auto& slot : session().buffers) {
		if (slot.data.data() == buffer) {
			slot.busy.clear();
			break;
		}
	}
}
void CUPTIAPI subscriber(void*, CUpti_CallbackDomain, CUpti_CallbackId, const void*) noexcept {}
uint64_t CUPTIAPI timestamp() noexcept {
	return unix_ns();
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
	bool failed = false;
	if (state.uvm.joinable()) {
		state.uvm.request_stop();
		state.uvm.join();
	}
	while (state.enabled) {
		if (cuptiActivityDisable(kinds[--state.enabled]) != CUPTI_SUCCESS)
			failed = true;
	}
	if (state.registered && cuptiActivityFlushAll(CUPTI_ACTIVITY_FLAG_FLUSH_FORCED) != CUPTI_SUCCESS)
		failed = true;
	if (state.subscriber && cuptiUnsubscribe(state.subscriber) != CUPTI_SUCCESS)
		failed = true;
	state.subscriber = nullptr;
	if (auto q = state.queue.exchange(nullptr)) {
		if (failed)
			q->lose(1);
		q->finish();
		state.dropped += q->dropped();
	}
	return failed ? -1 : 0;
}
}  // namespace

extern "C" int etrace_activity_start() {
	auto& state = session();
	std::lock_guard lock(state.control);
	if (state.registered || state.queue.load())
		return -1;
	try {
		auto queue = std::make_shared<Queue>("etrace-cupti", kActivityQueueCapacity);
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
		state.queue.store(queue);
		auto fail = [&](const char* why) {
			int status = close_session(state);
			report(false, status ? "cupti_cleanup_error" : why);
			return -1;
		};
		if (cuptiSetThreadIdType(CUPTI_ACTIVITY_THREAD_ID_TYPE_SYSTEM) != CUPTI_SUCCESS ||
		    cuptiActivityRegisterTimestampCallback(timestamp) != CUPTI_SUCCESS ||
		    cuptiActivityRegisterCallbacks(request, complete) != CUPTI_SUCCESS)
			return fail("cupti_registration_error");
		state.registered = true;
#if CUPTI_API_VERSION == 130001
		if (cuptiActivityEnableCudaEventDeviceTimestamps(1) != CUPTI_SUCCESS)
			return fail("cupti_event_timing_error");
#endif
		if (cuptiActivityFlushPeriod(100) != CUPTI_SUCCESS)
			return fail("cupti_flush_period_error");
		for (auto kind : kinds) {
			if (cuptiActivityEnable(kind) != CUPTI_SUCCESS)
				return fail("cupti_activity_enable_error");
			++state.enabled;
		}
		if (std::atexit([] { etrace_activity_stop(); }) != 0)
			return fail("cupti_shutdown_registration_error");
		report(true, "");
		return 0;
	} catch (...) {
		if (state.queue.load())
			close_session(state);
		return -1;
	}
}
extern "C" int etrace_activity_enable_uvm(uint32_t seconds) {
	auto& state = session();
	std::lock_guard guard(state.control);
	auto queue = state.queue.load();
	if (!seconds || seconds > 300 || !queue || state.uvm.joinable())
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
	report(false, rc ? "cupti_flush_or_shutdown_error" : "session_closed");
	return rc;
}
extern "C" uint64_t etrace_activity_dropped() {
	auto& state = session();
	auto queue = state.queue.load();
	return queue ? queue->dropped() : state.dropped.load();
}
extern "C" int etrace_activity_push(uint64_t id) {
	return id && session().queue.load() &&
	                       cuptiActivityPushExternalCorrelationId(CUPTI_EXTERNAL_CORRELATION_KIND_CUSTOM2, id) ==
	                               CUPTI_SUCCESS
	               ? 0
	               : -1;
}
extern "C" int etrace_activity_pop(uint64_t id) {
	uint64_t found = 0;
	return id && session().queue.load() &&
	                       cuptiActivityPopExternalCorrelationId(CUPTI_EXTERNAL_CORRELATION_KIND_CUSTOM2, &found) ==
	                               CUPTI_SUCCESS &&
	                       found == id
	               ? 0
	               : -1;
}
extern "C" int InitializeInjection() {
	return etrace_activity_start() == 0 ? 1 : 0;
}
