// SPDX-License-Identifier: Apache-2.0
// One process per gpu.py workload. This diagnostic does not produce SDK evidence.
#include <cupti.h>
#include <dlfcn.h>
#include <fcntl.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cinttypes>
#include <cstdio>
#include <cstdlib>
#include <mutex>
#include <span>

namespace {
#if CUPTI_API_VERSION == 26
using Kernel = CUpti_ActivityKernel9;
#elif CUPTI_API_VERSION == 130001
using Kernel = CUpti_ActivityKernel10;
#else
#error "Expected CUDA 12.8 or 13.0 CUPTI headers"
#endif

constexpr std::array minimal = {CUPTI_ACTIVITY_KIND_CONCURRENT_KERNEL, CUPTI_ACTIVITY_KIND_MEMCPY};
constexpr std::array full = {CUPTI_ACTIVITY_KIND_DEVICE,
                             CUPTI_ACTIVITY_KIND_DRIVER,
                             CUPTI_ACTIVITY_KIND_RUNTIME,
                             CUPTI_ACTIVITY_KIND_CONCURRENT_KERNEL,
                             CUPTI_ACTIVITY_KIND_MEMCPY,
                             CUPTI_ACTIVITY_KIND_MEMSET,
                             CUPTI_ACTIVITY_KIND_MEMCPY2,
                             CUPTI_ACTIVITY_KIND_CONTEXT,
                             CUPTI_ACTIVITY_KIND_SYNCHRONIZATION,
#if CUPTI_API_VERSION == 130001
                             CUPTI_ACTIVITY_KIND_CUDA_EVENT,
#endif
                             CUPTI_ACTIVITY_KIND_EXTERNAL_CORRELATION,
                             CUPTI_ACTIVITY_KIND_GRAPH_TRACE};

constexpr unsigned iterations = 38;
constexpr uint64_t copy_bytes = 16ULL << 20;
struct Sample {
	uint32_t kind, device, context, stream, correlation, copy_kind;
	uint64_t start, end, bytes;
};

struct Buffer {
	std::atomic_flag busy{};
	alignas(16) std::array<uint8_t, 256 * 1024> data;
};

struct Capture {
	std::array<Sample, 256> rows{};
	size_t count = 0;
	size_t dropped = 0;
	unsigned errors = 0, first_error = 0;
	unsigned kernels = 0, copies = 0, h2d = 0, d2h = 0, d2d = 0;
	unsigned driver = 0, runtime = 0, events = 0, sync = 0, other = 0;
	int event_timing = -1;

	bool check(CUptiResult result) noexcept {
		if (result == CUPTI_SUCCESS)
			return true;
		if (!first_error)
			first_error = static_cast<unsigned>(result);
		++errors;
		return false;
	}

	template <class T>
	void append(const T& row, uint32_t direction = 0, uint64_t bytes = 0) noexcept {
		if (count == rows.size()) {
			++dropped;
			return;
		}
		if (!row.start || row.end <= row.start)
			++errors;
		rows[count++] = {static_cast<uint32_t>(row.kind),
		                 row.deviceId,
		                 row.contextId,
		                 row.streamId,
		                 row.correlationId,
		                 direction,
		                 row.start,
		                 row.end,
		                 bytes};
	}

	void record(const CUpti_Activity* activity) noexcept {
		switch (activity->kind) {
			case CUPTI_ACTIVITY_KIND_CONCURRENT_KERNEL:
				++kernels;
				append(*reinterpret_cast<const Kernel*>(activity));
				break;
			case CUPTI_ACTIVITY_KIND_MEMCPY: {
				const auto& copy = *reinterpret_cast<const CUpti_ActivityMemcpy6*>(activity);
				++copies;
				if (copy.bytes != copy_bytes)
					++errors;
				h2d += copy.copyKind == CUPTI_ACTIVITY_MEMCPY_KIND_HTOD;
				d2h += copy.copyKind == CUPTI_ACTIVITY_MEMCPY_KIND_DTOH;
				d2d += copy.copyKind == CUPTI_ACTIVITY_MEMCPY_KIND_DTOD;
				append(copy, copy.copyKind, copy.bytes);
				break;
			}
			case CUPTI_ACTIVITY_KIND_DRIVER:
				++driver;
				break;
			case CUPTI_ACTIVITY_KIND_RUNTIME:
				++runtime;
				break;
			case CUPTI_ACTIVITY_KIND_CUDA_EVENT:
				++events;
				break;
			case CUPTI_ACTIVITY_KIND_SYNCHRONIZATION:
				++sync;
				break;
			default:
				++other;
				break;
		}
	}
};

// The legacy CUPTI buffer API has no user-data pointer and cannot unregister callbacks.
enum class Phase { idle, starting, running, closed };
struct Session {
	std::atomic<Phase> phase{Phase::idle};
	std::array<Buffer, 64> pool{};
	std::mutex mutex;
	Capture capture;
	int mode = 0;
	std::span<const CUpti_ActivityKind> enabled;
	bool registered = false;
};

Session& session() {
	static Session state;
	return state;
}

uint64_t CUPTIAPI timestamp() noexcept {
	using namespace std::chrono;
	return duration_cast<nanoseconds>(system_clock::now().time_since_epoch()).count();
}

void CUPTIAPI request(uint8_t** data, size_t* size, size_t* limit) noexcept {
	for (auto& slot : session().pool) {
		if (!slot.busy.test_and_set()) {
			*data = slot.data.data();
			*size = slot.data.size();
			*limit = 0;
			return;
		}
	}
	// CUPTI may write its header even on a null buffer. Abort only this isolated trial.
	std::fputs("CUPTI reference buffer pool exhausted\n", stderr);
	std::_Exit(EXIT_FAILURE);
}

void CUPTIAPI complete(CUcontext context, uint32_t stream, uint8_t* data, size_t size, size_t valid) noexcept {
	auto& state = session();
	size_t dropped = 0;
	const auto status = cuptiActivityGetNumDroppedRecords(context, stream, &dropped);
	{
		std::lock_guard lock(state.mutex);
		auto& capture = state.capture;
		capture.check(status);
		capture.dropped += dropped;
		if (valid > size) {
			++capture.errors;
		} else if (valid) {
			CUpti_Activity* activity = nullptr;
			for (;;) {
				const auto rc = cuptiActivityGetNextRecord(data, valid, &activity);
				if (rc == CUPTI_ERROR_MAX_LIMIT_REACHED || !capture.check(rc))
					break;
				if (!activity) {
					++capture.errors;
					break;
				}
				capture.record(activity);
			}
		}
	}
	for (auto& slot : state.pool) {
		if (slot.data.data() == data) {
			slot.busy.clear();
			return;
		}
	}
	std::lock_guard lock(state.mutex);
	++state.capture.errors;
}

bool write_records(FILE* file, int mode, const Capture& capture) noexcept {
	for (size_t i = 0; i < capture.count; ++i) {
		const auto& r = capture.rows[i];
		const char* name = r.kind == CUPTI_ACTIVITY_KIND_CONCURRENT_KERNEL ? "cuda_kernel" : "cuda_memcpy";
		if (std::fprintf(file,
		                 R"({"kind":%u,"activity_kind":"%s","copy_kind":%u,"bytes":%)" PRIu64
		                 R"(,"device":%u,"context":%u,"stream":%u,"correlation":%u,"start":%)" PRIu64
		                 R"(,"end":%)" PRIu64 "}\n",
		                 r.kind, name, r.copy_kind, r.bytes, r.device, r.context, r.stream, r.correlation,
		                 r.start, r.end) < 0)
			return false;
	}
	return std::fprintf(file,
	                    R"({"kind":"summary","mode":%d,"abi":%u,"event_timing_rc":%d,"kernels":%u,"copies":%u)"
	                    R"(,"h2d":%u,"d2h":%u,"d2d":%u,"runtime":%u,"driver":%u,"events":%u,"sync":%u)"
	                    R"(,"other":%u,"dropped":%zu,"errors":%u,"first_cupti_error":%u})"
	                    "\n",
	                    mode, unsigned(CUPTI_API_VERSION), capture.event_timing, capture.kernels, capture.copies,
	                    capture.h2d, capture.d2h, capture.d2d, capture.runtime, capture.driver, capture.events,
	                    capture.sync, capture.other, capture.dropped, capture.errors, capture.first_error) >= 0;
}

bool save(int mode, const Capture& capture) noexcept {
	const int fd = open("reference.jsonl", O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, 0600);
	if (fd < 0)
		return false;
	FILE* file = fdopen(fd, "w");
	if (!file) {
		close(fd);
		return false;
	}
	const bool ok = write_records(file, mode, capture);
	return std::fclose(file) == 0 && ok;
}

bool check(Session& state, CUptiResult rc) {
	std::lock_guard lock(state.mutex);
	return state.capture.check(rc);
}

int finish(Session& state) {
	while (!state.enabled.empty()) {
		check(state, cuptiActivityDisable(state.enabled.back()));
		state.enabled = state.enabled.first(state.enabled.size() - 1);
	}
	if (state.registered)
		check(state, cuptiActivityFlushAll(CUPTI_ACTIVITY_FLAG_FLUSH_FORCED));
	Capture snapshot;
	{
		std::lock_guard lock(state.mutex);
		snapshot = state.capture;
	}
	if (snapshot.kernels != iterations || snapshot.copies != 3 * iterations || snapshot.h2d != iterations ||
	    snapshot.d2d != iterations || snapshot.d2h != iterations)
		++snapshot.errors;
	if (!save(state.mode, snapshot)) {
		std::fputs("CUPTI reference could not persist reference.jsonl\n", stderr);
		return -1;
	}
	return snapshot.errors || snapshot.dropped ? -1 : 0;
}

bool configure(Session& state) {
	uint32_t version = 0;
	if (!check(state, cuptiGetVersion(&version)) || version != CUPTI_API_VERSION ||
	    !check(state, cuptiSetThreadIdType(CUPTI_ACTIVITY_THREAD_ID_TYPE_SYSTEM)) ||
	    !check(state, cuptiActivityRegisterTimestampCallback(timestamp)) ||
	    !check(state, cuptiActivityRegisterCallbacks(request, complete)))
		return false;
	state.registered = true;
	if (state.mode == 1) {
		using Enable = CUptiResult(CUPTIAPI*)(uint8_t);
		if (auto enable = reinterpret_cast<Enable>(
		            dlsym(RTLD_DEFAULT, "cuptiActivityEnableCudaEventDeviceTimestamps"))) {
			auto rc = enable(1);
			std::lock_guard lock(state.mutex);
			state.capture.event_timing = int(rc);
			if (!state.capture.check(rc))
				return false;
		}
	}
	if (!check(state, cuptiActivityFlushPeriod(100)))
		return false;
	const auto kinds = state.mode == 1 ? std::span<const CUpti_ActivityKind>(full)
	                                   : std::span<const CUpti_ActivityKind>(minimal);
	for (const auto kind : kinds) {
		if (!check(state, cuptiActivityEnable(kind)))
			return false;
		state.enabled = kinds.first(state.enabled.size() + 1);
	}
	return true;
}
}  // namespace

extern "C" int reference_start(int mode) noexcept {
	auto& state = session();
	auto phase = Phase::idle;
	if ((mode != 0 && mode != 1) || !state.phase.compare_exchange_strong(phase, Phase::starting))
		return -1;
	state.mode = mode;
	try {
		if (!configure(state)) {
			state.phase = Phase::closed;
			finish(state);
			return -1;
		}
		state.phase = Phase::running;
		return 0;
	} catch (...) {
		state.phase = Phase::closed;
		std::fputs("CUPTI reference initialization failed\n", stderr);
		return -1;
	}
}

extern "C" int reference_stop() noexcept {
	auto& state = session();
	auto phase = Phase::running;
	if (!state.phase.compare_exchange_strong(phase, Phase::closed))
		return -1;
	try {
		return finish(state);
	} catch (...) {
		std::fputs("CUPTI reference shutdown failed\n", stderr);
		return -1;
	}
}
