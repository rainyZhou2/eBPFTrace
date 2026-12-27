// SPDX-License-Identifier: Apache-2.0
#include <dlfcn.h>
#include <link.h>
#include <nccl/err.h>
#include <nccl/profiler.h>
#include <unistd.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <cstring>
#include <format>
#include <memory>
#include <mutex>
#include <random>
#include <string>
#include <string_view>
#include <vector>
#include "publisher.h"

namespace {
using namespace etrace::sdk;

enum class PhaseKind : uint8_t {
	host_arrival = 1,
	enqueued = 2,
	device_ready = 3,
	transfer = 4,
	device_complete = 5,
};

const char* phase_name(PhaseKind kind) noexcept {
	switch (kind) {
		case PhaseKind::host_arrival:
			return "HOST_ARRIVAL";
		case PhaseKind::enqueued:
			return "ENQUEUED";
		case PhaseKind::device_ready:
			return "DEVICE_READY";
		case PhaseKind::transfer:
			return "TRANSFER";
		case PhaseKind::device_complete:
			return "DEVICE_COMPLETE";
	}
	return "PHASE_UNSPECIFIED";
}

struct PeerChannel {
	int peer;
	uint8_t channel;
};

struct Record {
	uint64_t when = 0, epoch = 0, comm = 0, sequence = 0, count = 0;
	uint64_t cuda_external_id = 0;
	int rank = 0, size = 0, root = -1, peer = -1;
	uint32_t tid = 0;
	char name[32]{}, dtype[32]{}, device_uuid[33]{};
	PhaseKind phase = PhaseKind::host_arrival;
	bool api_fallback = false;
	bool satisfied = false;
	uint8_t transfer_peer_count = 0;
	// Leave room for the communicator and the external CUDA correlation.
	std::array<PeerChannel, 30> transfer_peers{};
	bool peer_slot_overflow = false;
	bool transfer_outgoing = false;
};

// Both libcuda.so.1 (CUDA_INJECTION64_PATH) and libnccl.so.2 (NCCL_PROFILER_PLUGIN)
// dlopen plugins with RTLD_LOCAL, so RTLD_DEFAULT cannot cross between them.
// Acquire a non-loading handle to an already-mapped libetrace-cupti.so via RTLD_NOLOAD.
void* lookup_cupti_bridge_symbol(const char* sym) noexcept {
	if (void* p = dlsym(RTLD_DEFAULT, sym))
		return p;
	if (const char* inj = std::getenv("CUDA_INJECTION64_PATH"); inj && *inj) {
		if (void* h = dlopen(inj, RTLD_LAZY | RTLD_NOLOAD)) {
			void* p = dlsym(h, sym);
			dlclose(h);
			if (p)
				return p;
		}
	}
	struct Search {
		const char* sym;
		void* found;
	} state{sym, nullptr};
	dl_iterate_phdr(
	        [](dl_phdr_info* info, size_t, void* data) -> int {
		        auto* s = static_cast<Search*>(data);
		        if (!info || !info->dlpi_name || !*info->dlpi_name)
			        return 0;
		        std::string_view name(info->dlpi_name);
		        if (name.find("libetrace-cupti") == std::string_view::npos)
			        return 0;
		        if (void* h = dlopen(info->dlpi_name, RTLD_LAZY | RTLD_NOLOAD)) {
			        s->found = dlsym(h, s->sym);
			        dlclose(h);
			        if (s->found)
				        return 1;
		        }
		        return 0;
	        },
	        &state);
	return state.found;
}

int cupti_nccl_enter(uint64_t id) noexcept {
	using Fn = int (*)(uint64_t);
	auto fn = reinterpret_cast<Fn>(lookup_cupti_bridge_symbol("etrace_activity_nccl_enter"));
	return fn ? fn(id) : -1;
}

void cupti_nccl_exit(uint64_t id) noexcept {
	using Fn = int (*)(uint64_t);
	if (auto fn = reinterpret_cast<Fn>(lookup_cupti_bridge_symbol("etrace_activity_nccl_exit")))
		(void)fn(id);
}

bool cupti_current_device_uuid(char (&out_hex)[33]) noexcept {
	using Fn = int (*)(char*);
	if (auto fn = reinterpret_cast<Fn>(lookup_cupti_bridge_symbol("etrace_activity_current_device_uuid"))) {
		if (fn(out_hex) == 0 && out_hex[0] != '\0')
			return true;
	}
	// Fallback directly to already-loaded libcuda.so.1 so standalone etrace-nccl
	// without CUPTI injection still populates collective.device GPU UUIDs.
	void* cuda_lib = dlopen("libcuda.so.1", RTLD_LAZY | RTLD_NOLOAD);
	if (!cuda_lib)
		return false;
	struct RawUuid {
		char bytes[16];
	};
	using CuCtxGetDeviceFn = int (*)(int*);
	using CuDeviceGetUuidFn = int (*)(RawUuid*, int);
	auto get_dev = reinterpret_cast<CuCtxGetDeviceFn>(dlsym(cuda_lib, "cuCtxGetDevice"));
	void* uuid_sym = dlsym(cuda_lib, "cuDeviceGetUuid_v2");
	if (!uuid_sym)
		uuid_sym = dlsym(cuda_lib, "cuDeviceGetUuid");
	auto get_uuid = reinterpret_cast<CuDeviceGetUuidFn>(uuid_sym);
	int dev = 0;
	RawUuid uuid{};
	RawUuid empty{};
	const bool ok = get_dev && get_uuid && get_dev(&dev) == 0 && get_uuid(&uuid, dev) == 0 &&
	                std::memcmp(&uuid, &empty, sizeof(empty)) != 0;
	dlclose(cuda_lib);
	if (!ok)
		return false;
	static constexpr char kHex[] = "0123456789abcdef";
	for (size_t i = 0; i < 16; ++i) {
		const auto b = static_cast<unsigned char>(uuid.bytes[i]);
		out_hex[i * 2] = kHex[b >> 4];
		out_hex[i * 2 + 1] = kHex[b & 0x0f];
	}
	out_hex[32] = '\0';
	return true;
}

uint64_t next_nccl_token() noexcept {
	static const uint64_t prefix = [] {
		std::random_device rd;
		const uint64_t hi = (static_cast<uint64_t>(rd()) << 32) ^ static_cast<uint64_t>(getpid());
		return (hi & 0xffffffff00000000ULL) | 0x0100000000000000ULL;
	}();
	static std::atomic<uint64_t> counter{1};
	return prefix | (counter.fetch_add(1, std::memory_order_relaxed) & 0x00000000ffffffffULL);
}

uint64_t dtype_width(std::string_view type) noexcept {
	if (type == "ncclFloat32" || type == "ncclInt32" || type == "ncclUint32")
		return 4;
	if (type == "ncclFloat64" || type == "ncclInt64" || type == "ncclUint64")
		return 8;
	if (type == "ncclFloat16" || type == "ncclBfloat16")
		return 2;
	if (type == "ncclInt8" || type == "ncclUint8" || type == "ncclFloat8e4m3" || type == "ncclFloat8e5m2")
		return 1;
	return 0;
}

struct Encoder {
	void operator()(Publisher& out, const Record& r) const {
		if (r.peer_slot_overflow) {
			out.gap(1, "peer_slot_overflow");
			return;
		}
		std::string_view name(r.name), type(r.dtype);
		const uint64_t width = dtype_width(type);
		if (!width || r.count > UINT64_MAX / width) {
			out.gap(1, "nccl_unknown_dtype_or_size");
			return;
		}
		auto group = std::format("nccl-{:016x}", r.comm);
		Json operation = {{"name", name}, {"count", r.count}, {"dtype", type}};
		Json members = Json::array();
		std::string ns = std::format("{}:{}", r.api_fallback ? "nccl_v5_api" : "nccl_v5", name);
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
		Json resources = Json::array({identity("collective_group", group, r.epoch, out.job())});
		for (uint8_t i = 0; i < r.transfer_peer_count; ++i) {
			const auto [other, channel] = r.transfer_peers[i];
			const int src = r.transfer_outgoing ? r.rank : other;
			const int dst = r.transfer_outgoing ? other : r.rank;
			const auto token = std::format("{}:{}:{}:{}:{}:{}->{}:{}", group, r.epoch, ns.size(), ns,
			                               r.sequence, src, dst, channel);
			resources.push_back(identity("collective_transfer", token, r.epoch, out.job()));
		}
		if (r.cuda_external_id != 0)
			resources.push_back(
			        identity("cuda_external", std::to_string(r.cuda_external_id), 1, out.host()));
		Json fact;
		if (r.phase >= PhaseKind::device_ready) {
			fact["stamp"] =
			        out.stamp(r.when, "unix_proxy", std::max<uint64_t>(out.clock_error_ns(), 500000ULL));
		}
		fact["resources"] = std::move(resources);
		fact["point_predecessors_complete"] = true;
		if (r.phase == PhaseKind::host_arrival && r.tid != 0)
			fact["actor"] = out.thread(getpid(), r.tid);
		Json collective = {{"rank", r.rank},
		                   {"members", std::move(members)},
		                   {"sequence", r.sequence},
		                   {"group_uuid", group},
		                   {"membership_epoch", r.epoch},
		                   {"bytes", width * r.count},
		                   {"sequence_namespace", ns},
		                   {"operation", std::move(operation)},
		                   {"phase", phase_name(r.phase)}};
		if (r.device_uuid[0] != '\0')
			collective["device"] = identity("gpu", r.device_uuid, 1, out.host());
		if (r.satisfied)
			collective["outcome"] = "SATISFIED";
		fact["collective"] = std::move(collective);
		out.send(std::move(fact), r.when);
	}
};

struct ThreadLaunchScope {
	uint64_t token = 0;
	uint32_t depth = 0;
	bool cupti_active = false;
};

ThreadLaunchScope& thread_launch_scope() noexcept {
	thread_local ThreadLaunchScope state;
	return state;
}

uint64_t enter_thread_cupti_scope() noexcept {
	auto& tls = thread_launch_scope();
	if (tls.depth == 0) {
		const uint64_t tok = next_nccl_token();
		tls.cupti_active = (cupti_nccl_enter(tok) == 0);
		tls.token = tls.cupti_active ? tok : 0;
	}
	++tls.depth;
	return tls.token;
}

void exit_thread_cupti_scope() noexcept {
	auto& tls = thread_launch_scope();
	if (tls.depth == 0)
		return;
	if (--tls.depth == 0) {
		if (tls.cupti_active && tls.token != 0)
			cupti_nccl_exit(tls.token);
		tls.token = 0;
		tls.cupti_active = false;
	}
}

enum class HandleKind : uint64_t {
	pass_through = 1,
	coll_api = 2,
	task = 3,
	proxy_op = 4,
	proxy_step = 5,
	kernel_ch = 6,
	group_api = 7,
	group_launch = 8,
};

struct HandleBase {
	HandleKind kind;
};

struct Context;
struct GroupApiSlot;
struct ApiSlot;
struct TaskSlot;
struct ProxyOpSlot;

struct KernelChHandle {
	HandleBase base{HandleKind::kernel_ch};
	TaskSlot* task = nullptr;
	uint8_t channel_id = 0;
	bool active = false;
};

struct ProxyStepHandle {
	HandleBase base{HandleKind::proxy_step};
	ProxyOpSlot* op = nullptr;
};

struct ProxyOpSlot {
	HandleBase base{HandleKind::proxy_op};
	ProxyStepHandle step_handle{HandleBase{HandleKind::proxy_step}, this};
	std::atomic_flag used{};
	TaskSlot* task = nullptr;
	uint8_t peer_index = 0;
	bool is_send = false;
};

struct PeerAggregate {
	int peer = -1;
	uint8_t channel = 0;
	bool is_send = false;
	uint64_t ready_or_recv_ns = 0;
	uint64_t bytes = 0;
	uint32_t steps = 0;
};

struct ApiSlot {
	HandleBase base{HandleKind::coll_api};
	std::atomic_flag used{};
	std::atomic<bool> has_task_child{false};
	Context* owner = nullptr;
	GroupApiSlot* group = nullptr;
	uint64_t enqueued_ns = 0;
	Record event{};
};

struct GroupApiSlot {
	HandleBase base{HandleKind::group_api};
	std::atomic_flag used{};
	std::mutex mu;
	Context* owner = nullptr;
	bool holds_cupti_scope = false;
	uint8_t child_count = 0;
	std::array<ApiSlot*, 32> children{};
};

struct GroupLaunchSlot {
	HandleBase base{HandleKind::group_launch};
	std::atomic_flag used{};
	bool holds_cupti_scope = false;
};

struct TaskSlot {
	HandleBase base{HandleKind::task};
	std::atomic_flag used{};
	std::mutex mu;
	Context* owner = nullptr;
	Record event{};
	uint64_t nccl_token = 0;
	bool cupti_scope_active = false;
	bool host_stopped = false;
	uint8_t expected_channels = 0;
	uint32_t active_children = 0;
	uint32_t kernels_started = 0;
	uint32_t kernels_completed = 0;
	uint64_t earliest_ready_ns = 0;
	uint64_t latest_complete_ns = 0;
	uint8_t peer_count = 0;
	std::array<PeerAggregate, 64> peers{};
	bool peer_slot_overflow = false;
	std::array<KernelChHandle, 64> kernels{};

	void note_ready_locked(uint64_t ts) noexcept {
		if (ts && (!earliest_ready_ns || ts < earliest_ready_ns))
			earliest_ready_ns = ts;
	}
	void note_complete_locked(uint64_t ts) noexcept {
		if (ts > latest_complete_ns)
			latest_complete_ns = ts;
	}
	PeerAggregate* ensure_peer_locked(int peer, uint8_t channel, bool is_send) noexcept {
		for (uint8_t i = 0; i < peer_count; ++i) {
			if (peers[i].peer == peer && peers[i].channel == channel && peers[i].is_send == is_send)
				return &peers[i];
		}
		if (peer_count >= peers.size()) {
			peer_slot_overflow = true;
			return nullptr;
		}
		auto& p = peers[peer_count++];
		p = PeerAggregate{peer, channel, is_send, 0, 0, 0};
		return &p;
	}
};

struct Context {
	uint64_t comm, epoch;
	int rank, size;
	pid_t pid;
	std::mutex device_mu;
	char device_uuid[33]{};
	HandleBase group_token{HandleKind::pass_through};
	std::array<GroupApiSlot, 64> group_api_slots{};
	std::array<GroupLaunchSlot, 64> group_launch_slots{};
	std::array<ApiSlot, 256> api_slots{};
	std::array<TaskSlot, 256> pending{};
	std::array<ProxyOpSlot, 2048> proxy_ops{};
	std::array<std::atomic<uint64_t>, 8192> sequences{};
	std::array<std::atomic<uint64_t>, 32> api_sequences{};
	AsyncPublisher<Record, Encoder> events{"etrace-nccl"};

	Context(uint64_t id, uint64_t generation, int local, int n)
	    : comm(id), epoch(generation), rank(local), size(n), pid(getpid()) {
		(void)cupti_current_device_uuid(device_uuid);
	}

	void copy_device_uuid(char (&dst)[33]) noexcept {
		std::lock_guard lock(device_mu);
		if (device_uuid[0] == '\0')
			(void)cupti_current_device_uuid(device_uuid);
		if (device_uuid[0] != '\0')
			std::memcpy(dst, device_uuid, sizeof(dst));
	}
};

bool copy(char (&to)[32], const char* from) noexcept {
	if (!from || !*from)
		return false;
	auto length = strnlen(from, sizeof(to));
	if (length >= sizeof(to))
		return false;
	std::memcpy(to, from, length + 1);
	return true;
}

size_t api_op_bucket(std::string_view func) noexcept {
	uint32_t h = 2166136261u;
	for (unsigned char c : func)
		h = (h ^ c) * 16777619u;
	return h % 32;
}

void emit_api_fallback(ApiSlot& slot) noexcept {
	Context* owner = slot.owner;
	if (owner && !slot.has_task_child.load(std::memory_order_relaxed)) {
		Record arrival = slot.event;
		const uint64_t seq = owner->api_sequences[api_op_bucket(arrival.name)].fetch_add(1);
		arrival.sequence = seq;
		arrival.phase = PhaseKind::host_arrival;
		Record enqueued = arrival;
		enqueued.when = std::max(arrival.when, slot.enqueued_ns ? slot.enqueued_ns : unix_ns());
		enqueued.phase = PhaseKind::enqueued;
		enqueued.tid = 0;
		owner->events.push(arrival);
		owner->events.push(enqueued);
	}
	slot.owner = nullptr;
	slot.group = nullptr;
	slot.enqueued_ns = 0;
	slot.used.clear();
}

void try_finalize_task(TaskSlot& slot) noexcept {
	std::vector<Record> to_emit;
	bool overflow = false;
	Context* owner = nullptr;
	{
		std::lock_guard lock(slot.mu);
		if (!slot.owner || !slot.host_stopped || slot.active_children != 0 ||
		    slot.kernels_completed < slot.expected_channels) {
			return;
		}
		owner = slot.owner;
		overflow = slot.peer_slot_overflow;
		if (!overflow && slot.earliest_ready_ns > 0) {
			try {
				Record ready = slot.event;
				ready.when = slot.earliest_ready_ns;
				ready.phase = PhaseKind::device_ready;
				ready.cuda_external_id = slot.nccl_token;
				ready.satisfied = false;
				ready.transfer_outgoing = true;
				ready.transfer_peer_count = 0;
				for (uint8_t i = 0; i < slot.peer_count; ++i) {
					const auto& p = slot.peers[i];
					if (p.is_send && p.steps > 0) {
						if (ready.transfer_peer_count == ready.transfer_peers.size()) {
							ready.peer_slot_overflow = true;
							break;
						}
						ready.transfer_peers[ready.transfer_peer_count++] = {p.peer, p.channel};
					}
				}
				to_emit.push_back(ready);

				uint64_t max_phase_ns = ready.when;
				for (uint8_t i = 0; !ready.peer_slot_overflow && i < slot.peer_count; ++i) {
					const auto& p = slot.peers[i];
					if (!p.is_send && p.steps > 0 && p.ready_or_recv_ns > 0) {
						Record xfer = slot.event;
						xfer.when = std::max(ready.when, p.ready_or_recv_ns);
						xfer.phase = PhaseKind::transfer;
						xfer.satisfied = false;
						xfer.transfer_outgoing = false;
						xfer.transfer_peer_count = 1;
						xfer.transfer_peers[0] = {p.peer, p.channel};
						max_phase_ns = std::max(max_phase_ns, xfer.when);
						to_emit.push_back(xfer);
					}
				}

				if (!ready.peer_slot_overflow && slot.kernels_started > 0 &&
				    slot.kernels_completed == slot.kernels_started && slot.latest_complete_ns > 0) {
					Record done = slot.event;
					done.when = std::max(max_phase_ns, slot.latest_complete_ns);
					done.phase = PhaseKind::device_complete;
					done.satisfied = true;
					done.transfer_peer_count = 0;
					to_emit.push_back(done);
				}
			} catch (...) {
				owner->events.lose(1);
			}
		}
		slot.owner = nullptr;
		slot.nccl_token = 0;
		slot.cupti_scope_active = false;
		slot.host_stopped = false;
		slot.expected_channels = 0;
		slot.peer_count = 0;
		for (auto& k : slot.kernels)
			k.active = false;
		slot.used.clear();
	}
	if (owner) {
		if (overflow) {
			Record gap{};
			gap.peer_slot_overflow = true;
			owner->events.push(gap);
		}
		for (const auto& rec : to_emit)
			owner->events.push(rec);
	}
}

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
		*mask = ncclProfileGroupApi | ncclProfileCollApi | ncclProfileP2pApi | ncclProfileGroup |
		        ncclProfileColl | ncclProfileP2p | ncclProfileProxyOp | ncclProfileProxyStep |
		        ncclProfileKernelCh;
		*context = state.release();
		return ncclSuccess;
	} catch (...) {
		if (log)
			log(NCCL_LOG_WARN, NCCL_INIT, __FILE__, __LINE__,
			    "eTrace profiler unavailable: check SDK configuration");
		return ncclSystemError;
	}
}

ncclResult_t start(void* ctx, void** handle, ncclProfilerEventDescr_v5_t* event) noexcept {
	if (!handle || !event)
		return ncclInvalidArgument;
	*handle = nullptr;
	if (!ctx)
		return ncclSuccess;
	auto& state = *static_cast<Context*>(ctx);

	if (event->type == ncclProfileGroupApi) {
		for (auto& gslot : state.group_api_slots) {
			if (!gslot.used.test_and_set()) {
				(void)enter_thread_cupti_scope();
				std::lock_guard lock(gslot.mu);
				gslot.owner = &state;
				gslot.holds_cupti_scope = true;
				gslot.child_count = 0;
				*handle = &gslot;
				return ncclSuccess;
			}
		}
		*handle = &state.group_token;
		return ncclSuccess;
	}

	if (event->type == ncclProfileGroup) {
		if (event->parentObj &&
		    static_cast<const HandleBase*>(event->parentObj)->kind == HandleKind::coll_api) {
			static_cast<ApiSlot*>(event->parentObj)->has_task_child.store(true, std::memory_order_relaxed);
		}
		for (auto& lslot : state.group_launch_slots) {
			if (!lslot.used.test_and_set()) {
				(void)enter_thread_cupti_scope();
				lslot.holds_cupti_scope = true;
				*handle = &lslot;
				return ncclSuccess;
			}
		}
		*handle = &state.group_token;
		return ncclSuccess;
	}

	if (event->type == ncclProfileP2pApi) {
		*handle = &state.group_token;
		return ncclSuccess;
	}

	if (event->type == ncclProfileCollApi) {
		Record r{};
		r.when = unix_ns();
		r.epoch = state.epoch;
		r.comm = state.comm;
		r.size = state.size;
		r.rank = state.rank;
		r.tid = gettid();
		r.peer = -1;
		r.count = event->collApi.count;
		r.root = event->collApi.root;
		r.api_fallback = true;
		state.copy_device_uuid(r.device_uuid);
		if (!copy(r.name, event->collApi.func) || !copy(r.dtype, event->collApi.datatype))
			return ncclSuccess;
		for (auto& slot : state.api_slots) {
			if (!slot.used.test_and_set()) {
				slot.owner = &state;
				slot.group = nullptr;
				slot.enqueued_ns = 0;
				slot.has_task_child.store(false, std::memory_order_relaxed);
				slot.event = r;
				if (event->parentObj &&
				    static_cast<const HandleBase*>(event->parentObj)->kind == HandleKind::group_api) {
					auto* gslot = static_cast<GroupApiSlot*>(event->parentObj);
					std::lock_guard lock(gslot->mu);
					if (gslot->owner == &state && gslot->child_count < gslot->children.size()) {
						gslot->children[gslot->child_count++] = &slot;
						slot.group = gslot;
					}
				}
				*handle = &slot;
				return ncclSuccess;
			}
		}
		return ncclSuccess;
	}

	if (event->type == ncclProfileColl || event->type == ncclProfileP2p) {
		if (event->parentObj) {
			const auto* parent = static_cast<const HandleBase*>(event->parentObj);
			if (parent->kind == HandleKind::coll_api) {
				static_cast<ApiSlot*>(event->parentObj)
				        ->has_task_child.store(true, std::memory_order_relaxed);
			}
		}
		Record r{};
		r.when = unix_ns();
		r.epoch = state.epoch;
		r.comm = state.comm;
		r.size = state.size;
		r.rank = event->rank;
		r.tid = gettid();
		r.peer = -1;
		r.phase = PhaseKind::host_arrival;
		state.copy_device_uuid(r.device_uuid);
		uint8_t n_channels = 0;
		bool valid = r.rank == state.rank;
		if (event->type == ncclProfileColl) {
			const auto& c = event->coll;
			r.sequence = c.seqNumber;
			r.count = c.count;
			r.root = c.root;
			n_channels = std::min<uint8_t>(c.nChannels, 64);
			valid = valid && copy(r.name, c.func) && copy(r.dtype, c.datatype);
		} else {
			const auto& p = event->p2p;
			r.peer = p.peer;
			r.count = p.count;
			n_channels = std::min<uint8_t>(p.nChannels, 64);
			valid = valid && p.peer >= 0 && p.peer < r.size && p.peer != r.rank && copy(r.name, p.func) &&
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
					const uint64_t active_tok = enter_thread_cupti_scope();
					{
						std::lock_guard lock(slot.mu);
						slot.owner = &state;
						slot.event = r;
						slot.nccl_token = active_tok;
						slot.cupti_scope_active = true;
						slot.host_stopped = false;
						slot.expected_channels = n_channels;
						slot.active_children = 0;
						slot.kernels_started = 0;
						slot.kernels_completed = 0;
						slot.earliest_ready_ns = 0;
						slot.latest_complete_ns = 0;
						slot.peer_count = 0;
						slot.peer_slot_overflow = false;
						for (uint8_t ch = 0; ch < slot.kernels.size(); ++ch) {
							slot.kernels[ch].task = &slot;
							slot.kernels[ch].channel_id = ch;
							slot.kernels[ch].active = false;
						}
					}
					*handle = &slot;
					state.events.push(r);
					return ncclSuccess;
				}
			}
		}
		state.events.lose(1);
		return ncclSuccess;
	}

	if (event->type == ncclProfileKernelCh) {
		if (!event->parentObj || static_cast<const HandleBase*>(event->parentObj)->kind != HandleKind::task)
			return ncclSuccess;
		auto& task = *static_cast<TaskSlot*>(event->parentObj);
		const uint8_t ch = event->kernelCh.channelId;
		if (ch >= task.kernels.size())
			return ncclSuccess;
		const uint64_t now = unix_ns();
		std::lock_guard lock(task.mu);
		if (!task.owner || task.kernels[ch].active)
			return ncclSuccess;
		task.kernels[ch].active = true;
		++task.active_children;
		++task.kernels_started;
		task.note_ready_locked(now);
		*handle = &task.kernels[ch];
		return ncclSuccess;
	}

	if (event->type == ncclProfileProxyOp) {
		if (!event->parentObj || static_cast<const HandleBase*>(event->parentObj)->kind != HandleKind::task)
			return ncclSuccess;
		const auto& pop = event->proxyOp;
		if (pop.pid != state.pid || pop.peer < 0 || pop.peer >= state.size || pop.peer == state.rank ||
		    pop.nSteps <= 0)
			return ncclSuccess;
		auto& task = *static_cast<TaskSlot*>(event->parentObj);
		for (auto& op_slot : state.proxy_ops) {
			if (!op_slot.used.test_and_set()) {
				std::lock_guard lock(task.mu);
				auto* peer = task.owner
				                     ? task.ensure_peer_locked(pop.peer, pop.channelId, pop.isSend != 0)
				                     : nullptr;
				if (!peer) {
					op_slot.used.clear();
					return ncclSuccess;
				}
				++task.active_children;
				op_slot.task = &task;
				op_slot.peer_index = static_cast<uint8_t>(peer - task.peers.data());
				op_slot.is_send = (pop.isSend != 0);
				*handle = &op_slot;
				return ncclSuccess;
			}
		}
		std::lock_guard lock(task.mu);
		if (task.owner)
			task.peer_slot_overflow = true;
		return ncclSuccess;
	}

	if (event->type == ncclProfileProxyStep) {
		if (!event->parentObj || static_cast<const HandleBase*>(event->parentObj)->kind != HandleKind::proxy_op)
			return ncclSuccess;
		auto& op_slot = *static_cast<ProxyOpSlot*>(event->parentObj);
		*handle = &op_slot.step_handle;
		return ncclSuccess;
	}

	return ncclSuccess;
}

ncclResult_t stop(void* handle) noexcept {
	if (!handle)
		return ncclSuccess;
	const auto kind = static_cast<const HandleBase*>(handle)->kind;
	if (kind == HandleKind::pass_through)
		return ncclSuccess;

	if (kind == HandleKind::group_launch) {
		auto& lslot = *static_cast<GroupLaunchSlot*>(handle);
		if (lslot.holds_cupti_scope) {
			lslot.holds_cupti_scope = false;
			exit_thread_cupti_scope();
		}
		lslot.used.clear();
		return ncclSuccess;
	}

	if (kind == HandleKind::group_api) {
		auto& gslot = *static_cast<GroupApiSlot*>(handle);
		std::array<ApiSlot*, 32> children{};
		uint8_t count = 0;
		bool release_scope = false;
		{
			std::lock_guard lock(gslot.mu);
			count = gslot.child_count;
			children = gslot.children;
			release_scope = gslot.holds_cupti_scope;
			gslot.holds_cupti_scope = false;
			gslot.child_count = 0;
			gslot.owner = nullptr;
		}
		if (release_scope)
			exit_thread_cupti_scope();
		for (uint8_t i = 0; i < count; ++i) {
			if (children[i])
				emit_api_fallback(*children[i]);
		}
		gslot.used.clear();
		return ncclSuccess;
	}

	if (kind == HandleKind::coll_api) {
		auto& slot = *static_cast<ApiSlot*>(handle);
		slot.enqueued_ns = std::max(slot.event.when, unix_ns());
		if (!slot.group)
			emit_api_fallback(slot);
		return ncclSuccess;
	}

	if (kind == HandleKind::task) {
		auto& slot = *static_cast<TaskSlot*>(handle);
		Record enqueued{};
		Context* owner = nullptr;
		bool release_scope = false;
		{
			std::lock_guard lock(slot.mu);
			if (slot.host_stopped || !slot.owner)
				return ncclSuccess;
			slot.host_stopped = true;
			if (slot.cupti_scope_active) {
				release_scope = true;
				slot.cupti_scope_active = false;
			}
			owner = slot.owner;
			enqueued = slot.event;
			enqueued.when = std::max(enqueued.when, unix_ns());
			enqueued.phase = PhaseKind::enqueued;
		}
		if (release_scope)
			exit_thread_cupti_scope();
		owner->events.push(enqueued);
		try_finalize_task(slot);
		return ncclSuccess;
	}

	if (kind == HandleKind::kernel_ch) {
		auto& k = *static_cast<KernelChHandle*>(handle);
		if (!k.task)
			return ncclSuccess;
		TaskSlot& task = *k.task;
		const uint64_t now = unix_ns();
		bool was_active = false;
		{
			std::lock_guard lock(task.mu);
			if (k.active) {
				k.active = false;
				was_active = true;
				if (task.active_children > 0)
					--task.active_children;
				++task.kernels_completed;
				task.note_complete_locked(now);
			}
		}
		if (was_active)
			try_finalize_task(task);
		return ncclSuccess;
	}

	if (kind == HandleKind::proxy_op) {
		auto& op = *static_cast<ProxyOpSlot*>(handle);
		TaskSlot* task = op.task;
		if (!task) {
			op.used.clear();
			return ncclSuccess;
		}
		const uint64_t now = unix_ns();
		{
			std::lock_guard lock(task->mu);
			if (task->active_children > 0)
				--task->active_children;
			task->note_complete_locked(now);
		}
		op.task = nullptr;
		op.used.clear();
		try_finalize_task(*task);
		return ncclSuccess;
	}

	if (kind == HandleKind::proxy_step) {
		auto& step = *static_cast<ProxyStepHandle*>(handle);
		if (!step.op || !step.op->task)
			return ncclSuccess;
		TaskSlot& task = *step.op->task;
		const uint64_t now = unix_ns();
		std::lock_guard lock(task.mu);
		auto& peer = task.peers[step.op->peer_index];
		if (!step.op->is_send && peer.steps > 0 && !peer.ready_or_recv_ns)
			peer.ready_or_recv_ns = now;
		return ncclSuccess;
	}

	return ncclSuccess;
}

ncclResult_t update(void* handle, ncclProfilerEventState_v5_t state, ncclProfilerEventStateArgs_v5_t* args) noexcept {
	if (!handle)
		return ncclSuccess;
	const auto kind = static_cast<const HandleBase*>(handle)->kind;
	if (kind == HandleKind::proxy_step) {
		auto& step = *static_cast<ProxyStepHandle*>(handle);
		if (!step.op || !step.op->task)
			return ncclSuccess;
		TaskSlot& task = *step.op->task;
		const uint64_t now = unix_ns();
		std::lock_guard lock(task.mu);
		auto* p = &task.peers[step.op->peer_index];
		if (step.op->is_send && state == ncclProfilerProxyStepSendWait) {
			++p->steps;
			if (args)
				p->bytes += args->proxyStep.transSize;
			if (!p->ready_or_recv_ns)
				p->ready_or_recv_ns = now;
			task.note_ready_locked(now);
		} else if (!step.op->is_send &&
		           (state == ncclProfilerProxyStepRecvFlushWait || state == ncclProfilerProxyStepRecvGPUWait ||
		            state == ncclProfilerProxyStepRecvWait)) {
			if (state == ncclProfilerProxyStepRecvWait) {
				++p->steps;
			} else {
				if (p->steps == 0)
					++p->steps;
				if (args && state == ncclProfilerProxyStepRecvFlushWait)
					p->bytes += args->proxyStep.transSize;
				p->ready_or_recv_ns = std::max(p->ready_or_recv_ns, now);
			}
		}
	} else if (kind == HandleKind::kernel_ch && state == ncclProfilerKernelChStop) {
		auto& k = *static_cast<KernelChHandle*>(handle);
		if (k.task) {
			const uint64_t now = unix_ns();
			std::lock_guard lock(k.task->mu);
			k.task->note_complete_locked(now);
		}
	}
	return ncclSuccess;
}

ncclResult_t finalize(void* ctx) noexcept {
	std::unique_ptr<Context> state(static_cast<Context*>(ctx));
	if (state) {
		for (auto& gslot : state->group_api_slots) {
			if (gslot.used.test()) {
				for (uint8_t i = 0; i < gslot.child_count; ++i) {
					if (gslot.children[i])
						emit_api_fallback(*gslot.children[i]);
				}
				gslot.used.clear();
			}
		}
		for (auto& slot : state->pending) {
			if (slot.used.test()) {
				if (!slot.host_stopped || slot.active_children > 0 ||
				    (slot.kernels_started > 0 && slot.kernels_completed < slot.kernels_started)) {
					state->events.lose(1);
				}
				slot.used.clear();
			}
		}
	}
	return ncclSuccess;
}
}  // namespace

extern "C" {
__attribute__((visibility("default"))) ncclProfiler_v5_t ncclProfiler_v5 = {"eTrace", init,   start,
                                                                            stop,     update, finalize};
}
