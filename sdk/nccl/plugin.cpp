// SPDX-License-Identifier: Apache-2.0
#include <nccl/err.h>
#include <nccl/profiler.h>
#include <unistd.h>
#include <array>
#include <cstring>
#include <format>
#include <memory>
#include "publisher.h"

namespace {
using namespace etrace::sdk;

struct Record {
	uint64_t when, epoch, comm, sequence, count;
	int rank, size, root, peer;
	uint32_t tid;
	char name[32], dtype[32];
	bool stopped;
};
struct Encoder {
	void operator()(Publisher& out, const Record& r) const {
		std::string_view name(r.name), type(r.dtype);
		uint64_t width = 0;
		if (type == "ncclFloat32" || type == "ncclInt32" || type == "ncclUint32")
			width = 4;
		else if (type == "ncclFloat64" || type == "ncclInt64" || type == "ncclUint64")
			width = 8;
		else if (type == "ncclFloat16" || type == "ncclBfloat16")
			width = 2;
		else if (type == "ncclInt8" || type == "ncclUint8" || type == "ncclFloat8e4m3" ||
		         type == "ncclFloat8e5m2")
			width = 1;
		if (!width || r.count > UINT64_MAX / width) {
			out.gap(1, "nccl_unknown_dtype_or_size");
			return;
		}
		auto group = std::format("nccl-{:016x}", r.comm);
		Json operation = {{"name", name}, {"count", r.count}, {"dtype", type}};
		Json members = Json::array();
		std::string ns = std::format("nccl_v5:{}", name);
		if (r.peer >= 0) {
			int src = name == "Send" ? r.rank : r.peer;
			int dst = name == "Send" ? r.peer : r.rank;
			ns = std::format("nccl_v5:p2p:{}:{}", src, dst);
			operation["direction"] = name == "Send" ? "send" : "recv";
			members = {std::min(src, dst), std::max(src, dst)};
		} else {
			for (int i = 0; i < r.size; ++i)
				members.push_back(i);
			if (name == "Reduce" || name == "Broadcast" || name == "Gather" || name == "Scatter") {
				if (r.root < 0 || r.root >= r.size) {
					out.gap(1, "invalid_nccl_root");
					return;
				}
				operation["root"] = r.root;
			}
		}
		Json fact;
		fact["resources"] = Json::array({identity("collective_group", group, r.epoch, out.job())});
		fact["actor"] = out.thread(getpid(), r.tid);
		fact["collective"] = {{"rank", r.rank},
		                      {"members", members},
		                      {"sequence", r.sequence},
		                      {"group_uuid", group},
		                      {"membership_epoch", r.epoch},
		                      {"bytes", width * r.count},
		                      {"sequence_namespace", ns},
		                      {"operation", operation},
		                      {"phase", r.stopped ? "ENQUEUED" : "HOST_ARRIVAL"}};
		out.send(std::move(fact), r.when);
	}
};

struct Context;
struct Slot {
	Context* owner = nullptr;
	Record event{};
	std::atomic_flag used{};
};
struct Context {
	uint64_t comm, epoch;
	int rank, size;
	std::array<Slot, 256> pending{};
	std::array<std::atomic<uint64_t>, 8192> sequences{};
	AsyncPublisher<Record, Encoder> events{"etrace-nccl"};
	Context(uint64_t id, uint64_t generation, int local, int n)
	    : comm(id), epoch(generation), rank(local), size(n) {}
};

ncclResult_t init(void** context, uint64_t id, int* mask, const char*, int, int n, int rank,
                  ncclDebugLogger_t log) noexcept {
	if (!context || !mask)
		return ncclInvalidArgument;
	*context = nullptr;
	if (!id || n < 1 || n > 4096 || rank < 0 || rank >= n)
		return ncclInvalidArgument;
	try {
		auto epoch = setting("ETRACE_MEMBERSHIP_EPOCH");
		if (!epoch)
			return ncclInvalidArgument;
		auto state = std::make_unique<Context>(id, epoch, rank, n);
		*mask = ncclProfileColl | ncclProfileP2p;
		*context = state.release();
		return ncclSuccess;
	} catch (...) {
		if (log)
			log(NCCL_LOG_WARN, NCCL_INIT, __FILE__, __LINE__,
			    "eTrace profiler unavailable: check SDK configuration");
		return ncclSystemError;
	}
}

bool copy(char (&to)[32], const char* from) noexcept {
	if (!from || !*from)
		return false;
	auto length = strnlen(from, sizeof(to));
	if (length >= sizeof(to))
		return false;
	std::memcpy(to, from, length + 1);
	return true;
}

ncclResult_t start(void* ctx, void** handle, ncclProfilerEventDescr_v5_t* event) noexcept {
	if (!handle || !event)
		return ncclInvalidArgument;
	*handle = nullptr;
	if (!ctx || (event->type != ncclProfileColl && event->type != ncclProfileP2p))
		return ncclSuccess;
	auto& state = *static_cast<Context*>(ctx);
	Record r{};
	r.when = unix_ns();
	r.epoch = state.epoch;
	r.comm = state.comm;
	r.size = state.size;
	r.rank = event->rank;
	r.tid = gettid();
	r.peer = -1;
	bool valid = r.rank == state.rank;
	if (event->type == ncclProfileColl) {
		const auto& c = event->coll;
		r.sequence = c.seqNumber;
		r.count = c.count;
		r.root = c.root;
		valid = valid && copy(r.name, c.func) && copy(r.dtype, c.datatype);
	} else {
		const auto& p = event->p2p;
		r.peer = p.peer;
		r.count = p.count;
		valid = valid && p.peer >= 0 && p.peer < r.size && r.peer != r.rank && copy(r.name, p.func) &&
		        copy(r.dtype, p.datatype);
		if (valid) {
			std::string_view name(r.name);
			valid = name == "Send" || name == "Recv";
			r.sequence = state.sequences[p.peer * 2 + (name == "Recv")].fetch_add(1);
		}
	}
	if (valid) {
		for (auto& slot : state.pending) {
			if (!slot.used.test_and_set()) {
				slot.event = r;
				slot.owner = &state;
				*handle = &slot;
				state.events.push(r);
				return ncclSuccess;
			}
		}
	}
	state.events.lose(1);
	return ncclSuccess;
}

ncclResult_t stop(void* handle) noexcept {
	if (handle) {
		auto& slot = *static_cast<Slot*>(handle);
		auto r = slot.event;
		r.when = unix_ns();
		r.stopped = true;
		slot.owner->events.push(r);
		slot.used.clear();
	}
	return ncclSuccess;
}
ncclResult_t update(void*, ncclProfilerEventState_v5_t, ncclProfilerEventStateArgs_v5_t*) noexcept {
	return ncclSuccess;
}
ncclResult_t finalize(void* ctx) noexcept {
	std::unique_ptr<Context> state(static_cast<Context*>(ctx));
	if (state)
		for (auto& slot : state->pending)
			if (slot.used.test())
				state->events.lose(1);
	return ncclSuccess;
}
}  // namespace

extern "C" {
__attribute__((visibility("default"))) ncclProfiler_v5_t ncclProfiler_v5 = {"eTrace", init,   start,
                                                                            stop,     update, finalize};
}
