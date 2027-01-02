// SPDX-License-Identifier: Apache-2.0
#include <dlfcn.h>
#include <link.h>
#include <nccl/err.h>
#include <nccl/profiler.h>
#include <unistd.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cstdio>
#include <cstring>
#include <format>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>
#include "etrace_phases.h"
#include "publisher.h"
#include "receive_probe.h"

namespace {
using namespace etrace::sdk;

struct PeerChannel {
	int peer;
	uint8_t channel;
};

struct OperationScope {
	uint64_t token = 0;
	uint32_t attempt = 0;
};

struct PendingReceive {
	int device = -1;
	uint32_t qp = 0;
	uint64_t wr = 0;
	uint64_t ticket = 0;
	etrace_receive_tag tag{};
};

struct ReceiveTickets {
	std::array<uint64_t, 16> tickets{};
	uint8_t count = 0;
	bool ambiguous = false;
};
auto& pending_receives() noexcept {
	thread_local std::array<PendingReceive, 128> pending{};
	return pending;
}
// A post and its profiler callbacks must share a proxy thread. Keep no pointer into a task after a callback.
uint64_t& claimed_receive(uint64_t ticket) noexcept {
	thread_local std::array<uint64_t, 1024> slots{};
	return slots[ticket % slots.size()];
}
OperationScope& current_operation() noexcept {
	thread_local OperationScope scope;
	return scope;
}
struct Record {
	OperationScope bridge;
	uint64_t when = 0, epoch = 0, comm = 0, sequence = 0, count = 0;
	uint64_t cuda_external_id = 0, submitted = 0, copy_scope = 0;
	uint64_t kernel_channels = 0;
	int segment = -1;
	uint64_t segment_bytes = 0;
	ReceiveTickets receive{};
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
	bool channels_incomplete = false;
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

// The transport owner supplies this mapping. A proxy step number is local to
// its operation and cannot identify a remotely consumed WR by itself.
using SegmentKey =
        std::tuple<std::string, uint64_t, std::string, uint64_t, uint64_t, uint64_t, uint64_t, uint64_t, uint64_t>;
struct Transport {
	std::string id;
	uint64_t epoch, bytes;
};

std::map<SegmentKey, Transport> load_transports() {
	std::map<SegmentKey, Transport> entries;
	const auto doc = sdk_document("ETRACE_TRANSPORT_MAP_FILE", 2 << 20);
	if (doc.is_null())
		return entries;
	const auto* job = std::getenv("ETRACE_JOB_ID");
	const auto* host = std::getenv("ETRACE_HOST_ID");
	const auto& rows = doc.at("segments");
	if (!job || !host || doc.at("job_id") != job || doc.at("host_id") != host || !rows.is_array() ||
	    rows.size() > 4096)
		throw std::invalid_argument("invalid transport map");
	std::set<std::tuple<std::string, uint64_t, uint64_t, uint64_t>> consumed;
	for (const auto& row : rows) {
		auto number = [&](const char* field) { return json_uint(row.at(field)); };
		const SegmentKey key{row.at("group_uuid").get<std::string>(),
		                     number("epoch"),
		                     row.at("sequence_namespace").get<std::string>(),
		                     number("sequence"),
		                     number("rank"),
		                     number("peer_rank"),
		                     number("channel"),
		                     number("segment"),
		                     number("attempt")};
		const Transport binding{row.at("transfer_id").get<std::string>(), number("connection_epoch"),
		                        number("bytes")};
		if (!binding.bytes || binding.bytes > UINT32_MAX || !binding.epoch || binding.id.empty() ||
		    binding.id.size() > 64 ||
		    binding.id.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-") !=
		            std::string::npos ||
		    !consumed.emplace(binding.id, binding.epoch, number("channel"), number("segment")).second ||
		    !entries.emplace(key, binding).second)
			throw std::invalid_argument("ambiguous transport segment");
	}
	return entries;
}

struct Encoder {
	const bool extended = supports(33);
	DeviceCatalog devices = load_device_catalog();
	Json registration;
	size_t published = 0;
	std::map<SegmentKey, Transport> transports = load_transports();

	bool bind_large_group(Publisher& out, const Record& r, Json& fact, Json& collective) {
		if (registration.is_null()) {
			auto doc = sdk_document("ETRACE_MEMBERSHIP_FILE", 32 << 20);
			if (!doc.is_object() || doc.at("job_id") != out.job() || !doc.at("groups").is_array() ||
			    doc.at("groups").size() > 128)
				return false;
			Json match;
			for (auto& entry : doc.at("groups")) {
				if (entry.at("rank_space") == "RANK_LOCAL" &&
				    entry.at("group_uuid") == collective.at("group_uuid") &&
				    json_uint(entry.at("epoch")) == r.epoch) {
					if (!match.is_null())
						return false;
					match = std::move(entry);
				}
			}
			if (match.is_null() || match.at("count") != r.size ||
			    match.at("binding").at("local_rank") != r.rank ||
			    match.at("digest").get_ref<const std::string&>().size() != 88 ||
			    match.contains("chunks") != (r.rank == 0))
				return false;
			if (r.rank == 0) {
				const auto& chunks = match.at("chunks");
				if (!chunks.is_array() || chunks.size() > static_cast<size_t>(r.size))
					return false;
				int rank = 0;
				for (const auto& chunk : chunks) {
					if (!chunk.is_array() || chunk.empty() || chunk.size() > 256 ||
					    chunk.dump().size() > 58002)
						return false;
					for (const auto& binding : chunk)
						if (binding.at("local_rank") != rank++)
							return false;
				}
				if (rank != r.size || chunks.at(0).at(0) != match.at("binding"))
					return false;
			}
			registration = std::move(match);
		}
		const auto& row = registration.at("binding");
		const auto& device = row.at("device");
		const auto error = out.clock_error_ns();
		const auto first = r.phase >= PhaseKind::device_ready ? r.submitted : r.when;
		if (out.host().empty() || row.at("process").at("scope") != out.host() ||
		    device.at("scope") != out.host() ||
		    (collective.contains("device") &&
		     collective.at("device").at("opaque_id") != device.at("opaque_id")) ||
		    (collective.contains("device") && !collective.at("device").at("partial").get<bool>() &&
		     (collective.at("device").at("kind") != device.at("kind") ||
		      json_uint(collective.at("device").at("generation")) != json_uint(device.at("generation")))) ||
		    first < error || json_uint(row.at("valid_from_ns")) > first - error ||
		    r.when + error >= json_uint(row.at("valid_until_ns")))
			return false;
		if (r.rank == 0) {
			const auto& chunks = registration.at("chunks");
			for (; published < chunks.size(); ++published) {
				Json chunk{{"group_uuid", registration.at("group_uuid")},
				           {"epoch", r.epoch},
				           {"rank_space", "RANK_LOCAL"},
				           {"count", r.size},
				           {"chunk_index", published},
				           {"chunk_count", chunks.size()},
				           {"mappings", chunks.at(published)},
				           {"digest", registration.at("digest")}};
				if (!out.send({{"contract_revision", 1}, {"group_membership", std::move(chunk)}},
				              r.when))
					return false;
			}
		}
		fact["resources"].push_back(row.at("process"));
		collective.erase("members");
		collective["membership_ref"] = registration.at("digest");
		collective["device"] = device;
		return true;
	}

	void operator()(Publisher& out, const Record& r) {
		if (r.channels_incomplete) {
			out.gap(1, "nccl_kernel_channels_incomplete");
			return;
		}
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
			if (r.size <= 4096) {
				for (int i = 0; i < r.size; ++i)
					members.push_back(i);
			} else if (!extended) {
				out.gap(1, "unsupported_contract");
				return;
			}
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
			resources.push_back(identity(
			        "collective_transfer",
			        r.bridge.attempt ? std::format("{}:attempt:{}", token, r.bridge.attempt) : token,
			        r.epoch, out.job()));
		}
		if (r.cuda_external_id != 0)
			resources.push_back(
			        identity("cuda_external", std::to_string(r.cuda_external_id), 1, out.host()));
		Json fact;
		if (r.phase >= PhaseKind::device_ready) {
			if (!r.submitted || r.submitted > r.when) {
				out.gap(1, "nccl_proxy_clock_conflict");
				return;
			}
			// A callback only discovers a milestone between task creation and observation.
			const auto radius = (r.when - r.submitted + 1) / 2;
			fact["stamp"] = out.stamp(r.when - radius, "unix_proxy", out.clock_error_ns() + radius);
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
		if (r.device_uuid[0] != '\0') {
			const auto found = devices.find(r.device_uuid);
			const bool partition = found != devices.end() && found->second.physical_uuid != r.device_uuid;
			const auto gen = found != devices.end() ? found->second.generation : 0;
			collective["device"] =
			        identity(partition ? "gpu_partition" : "gpu", r.device_uuid, gen, out.host());
		}
		if (extended) {
			if (r.kernel_channels)
				fact["resources"].push_back(identity("nccl_kernel_channels",
				                                     std::format("v1:{:016x}", r.kernel_channels),
				                                     r.epoch, out.host()));
			if (r.copy_scope && r.peer >= 0 && r.phase == PhaseKind::device_complete)
				fact["resources"].push_back(
				        identity("nccl_copy_scope", std::to_string(r.copy_scope), 1, out.host()));
			fact["contract_revision"] = 1;
			collective["rank_space"] = "RANK_LOCAL";
			collective["attempt"] = r.bridge.attempt;
			if (r.bridge.token) {
				const auto id = std::to_string(r.bridge.token);
				collective["bridge_id"] = id;
				if (r.phase == PhaseKind::host_arrival)
					fact["resources"].push_back(
					        identity("operation_bridge", id, r.epoch, out.job()));
			}
			collective["phase_origin"] = r.phase >= PhaseKind::device_ready ? "nccl_proxy_callback"
			                             : r.api_fallback                   ? "nccl_api_callback"
			                                                                : "nccl_task_callback";
			if (r.peer >= 0) {
				const bool send = name == "Send";
				collective["src_rank"] = send ? r.rank : r.peer;
				collective["dst_rank"] = send ? r.peer : r.rank;
				collective["peer_rank"] = r.peer;
				collective["role"] = send ? "SEND" : "RECV";
				collective["ordered_channel"] = 0;
			}
			if (((r.size > 4096 && r.peer < 0) || r.bridge.token) &&
			    !bind_large_group(out, r, fact, collective)) {
				out.gap(1, "membership_registration_invalid");
				return;
			}
			if (r.phase == PhaseKind::transfer && r.transfer_peer_count == 1) {
				collective["role"] = r.transfer_outgoing ? "SEND" : "RECV";
				collective["peer_rank"] = r.transfer_peers[0].peer;
				collective["channel"] = r.transfer_peers[0].channel;
				if (r.segment >= 0)
					collective["segment"] = r.segment;
				if (r.segment >= 0 && !r.transfer_outgoing && r.segment_bytes) {
					const auto [peer, channel] = r.transfer_peers[0];
					const auto found =
					        transports.find({group, r.epoch, ns, r.sequence, r.rank, peer, channel,
					                         r.segment, r.bridge.attempt});
					if (r.segment_bytes > width * r.count) {
						out.gap(1, "transport_length_conflict");
						return;
					}
					fact["resources"].push_back(identity("rdma_segment_bytes",
					                                     std::to_string(r.segment_bytes), r.epoch,
					                                     out.job()));
					if (r.receive.count && found == transports.end()) {
						collective["outcome"] = "SATISFIED";
						for (uint8_t i = 0; i < r.receive.count; ++i) {
							auto tag = std::format("{}:{}:{}:{}:{}:{}",
							                       r.receive.tickets[i], r.bridge.attempt,
							                       peer, r.rank, channel, r.segment);
							fact["resources"].push_back(
							        identity("rdma_receive", tag, r.epoch, out.job()));
						}
					} else if (found != transports.end()) {
						const auto& t = found->second;
						if (t.bytes != r.segment_bytes) {
							out.gap(1, "transport_length_conflict");
							return;
						}
						collective["outcome"] = "SATISFIED";
						collective["transport_id"] = t.id;
						collective["connection_epoch"] = t.epoch;
						fact["resources"].push_back(
						        identity("rdma_transfer", t.id, t.epoch, out.job()));
						transports.erase(found);
					}
				}
			}
		}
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
	TaskSlot* task = nullptr;
	uint64_t received = 0, bytes = 0;
	int number = -1;
	uint8_t peer_index = 0;
	bool is_send = false;
	bool active = false;
	bool observed = false;

	ReceiveTickets receive{};
};

struct Segment {
	uint64_t when = 0;
	int number = -1;
	uint8_t peer_index = 0;
	uint64_t bytes = 0;
	ReceiveTickets receive{};
};

struct ProxyOpSlot {
	HandleBase base{HandleKind::proxy_op};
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

enum class HostProgress { active, stopping, enqueued };

struct TaskSlot {
	HandleBase base{HandleKind::task};
	std::atomic_flag used{};
	std::mutex mu;
	Context* owner = nullptr;
	Record event{};
	uint64_t nccl_token = 0;
	bool cupti_scope_active = false;
	HostProgress host = HostProgress::active;
	uint8_t expected_channels = 0;
	uint32_t active_children = 0;
	uint64_t completed_channels = 0;
	bool channel_conflict = false;
	uint64_t earliest_ready_ns = 0;
	uint64_t latest_complete_ns = 0;
	uint8_t peer_count = 0;
	std::array<PeerAggregate, 64> peers{};
	std::array<ProxyStepHandle, 128> steps{};
	std::array<Segment, 256> segments{};
	size_t segment_count = 0;
	bool peer_slot_overflow = false;
	std::array<KernelChHandle, std::numeric_limits<uint64_t>::digits> kernels{};

	TaskSlot() {
		for (uint8_t ch = 0; ch < kernels.size(); ++ch) {
			kernels[ch].task = this;
			kernels[ch].channel_id = ch;
		}
	}

	bool incomplete_channels_locked() const noexcept {
		return channel_conflict ||
		       (expected_channels && std::popcount(completed_channels) != expected_channels);
	}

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
	std::atomic<uint64_t> next_ticket{(uint64_t{std::random_device{}()} << 32) | std::random_device{}()};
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
	std::vector<std::atomic<uint64_t>> sequences;
	std::array<std::atomic<uint64_t>, 32> api_sequences{};
	const bool extended = supports(33);
	AsyncPublisher<Record, Encoder> events{"etrace-nccl", 4096, Encoder{extended, load_device_catalog(), {}, 0}};

	Context(uint64_t id, uint64_t generation, int local, int n)
	    : comm(id), epoch(generation), rank(local), size(n), pid(getpid()), sequences(2 * n) {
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
		std::array<Record, 2> pair{slot.event, slot.event};
		auto& [arrival, enqueued] = pair;
		const uint64_t seq = owner->api_sequences[api_op_bucket(arrival.name)].fetch_add(1);
		arrival.sequence = seq;
		arrival.phase = PhaseKind::host_arrival;
		enqueued.sequence = seq;
		enqueued.when = std::max(arrival.when, slot.enqueued_ns ? slot.enqueued_ns : unix_ns());
		enqueued.phase = PhaseKind::enqueued;
		enqueued.tid = 0;
		owner->events.push_batch(pair);
	}
	slot.owner = nullptr;
	slot.group = nullptr;
	slot.enqueued_ns = 0;
	slot.used.clear();
}

// The caller holds slot.mu. Each transfer consumes at most one slot between the two device phases.
size_t device_records(const TaskSlot& slot, bool extended, std::span<Record> records) noexcept {
	size_t used = 0;
	auto& ready = records[used++];
	ready = slot.event;
	ready.when = slot.earliest_ready_ns;
	ready.phase = PhaseKind::device_ready;
	ready.cuda_external_id = slot.nccl_token;
	ready.satisfied = false;
	ready.transfer_outgoing = true;
	ready.transfer_peer_count = 0;
	const bool reserve_cuda = (ready.size > 4096 || ready.bridge.token) && ready.peer < 0 && ready.cuda_external_id;
	for (uint8_t i = 0; i < slot.peer_count; ++i) {
		const auto& p = slot.peers[i];
		if (!p.is_send || !p.steps)
			continue;
		if (ready.transfer_peer_count == ready.transfer_peers.size() - (reserve_cuda ? 1 : 0)) {
			ready.peer_slot_overflow = true;
			return used;
		}
		ready.transfer_peers[ready.transfer_peer_count++] = {p.peer, p.channel};
	}

	auto transfer = [&](const PeerAggregate& peer, uint64_t when, int segment, uint64_t bytes) -> Record& {
		auto& xfer = records[used++];
		xfer = slot.event;
		xfer.when = when;
		xfer.segment = segment;
		xfer.segment_bytes = bytes;
		xfer.phase = PhaseKind::transfer;
		xfer.transfer_outgoing = peer.is_send;
		xfer.transfer_peer_count = 1;
		xfer.transfer_peers[0] = {peer.peer, peer.channel};
		return xfer;
	};
	if (extended) {
		for (size_t i = 0; i < slot.segment_count; ++i) {
			const auto& s = slot.segments[i];
			transfer(slot.peers[s.peer_index], s.when, s.number, s.bytes).receive = s.receive;
		}
	} else {
		for (uint8_t i = 0; i < slot.peer_count; ++i) {
			const auto& p = slot.peers[i];
			if (!p.is_send && p.steps > 0 && p.ready_or_recv_ns > 0)
				transfer(p, p.ready_or_recv_ns, -1, 0);
		}
	}
	if (slot.completed_channels && slot.latest_complete_ns > 0) {
		auto& done = records[used++];
		done = slot.event;
		if (slot.expected_channels && done.peer < 0)
			done.kernel_channels = slot.completed_channels;
		done.when = slot.latest_complete_ns;
		done.phase = PhaseKind::device_complete;
		done.copy_scope = slot.nccl_token;
		done.satisfied = true;
		done.transfer_peer_count = 0;
	}
	return used;
}

void try_finalize_task(TaskSlot& slot, bool enqueued = false) noexcept {
	std::unique_lock lock(slot.mu);
	// A last kernel callback can race with CUPTI scope exit. Keep the slot pinned until ENQUEUED is in the FIFO.
	if (enqueued)
		slot.host = HostProgress::enqueued;
	if (!slot.owner || slot.host != HostProgress::enqueued || slot.active_children != 0 ||
	    std::popcount(slot.completed_channels) < slot.expected_channels)
		return;

	auto& owner = *slot.owner;
	std::array<Record, 2> endpoints;
	std::vector<Record> expanded;
	std::span<Record> records(endpoints);
	size_t count = 0;
	bool allocation_failed = false;
	const bool incomplete = slot.incomplete_channels_locked();
	if (slot.peer_slot_overflow || incomplete) {
		endpoints[0].peer_slot_overflow = slot.peer_slot_overflow;
		endpoints[0].channels_incomplete = incomplete;
		count = 1;
	} else if (slot.earliest_ready_ns) {
		const auto transfers = owner.extended ? slot.segment_count : slot.peer_count;
		try {
			if (transfers) {
				expanded.resize(transfers + endpoints.size());
				records = expanded;
			}
			count = device_records(slot, owner.extended, records);
		} catch (...) {
			allocation_failed = true;
		}
	}
	slot.owner = nullptr;
	slot.nccl_token = 0;
	slot.cupti_scope_active = false;
	slot.host = HostProgress::active;
	slot.expected_channels = 0;
	slot.peer_count = 0;
	slot.used.clear();
	lock.unlock();
	if (allocation_failed)
		owner.events.lose(1);
	else
		owner.events.push_batch(records.first(count));
}

ncclResult_t init(void** context, uint64_t id, int* mask, const char*, int, int n, int rank,
                  ncclDebugLogger_t log) noexcept {
	if (!context || !mask)
		return ncclInvalidArgument;
	*context = nullptr;
	if (!id || n < 1 || n > 50000 || rank < 0 || rank >= n)
		return ncclInvalidArgument;
	try {
		auto epoch = setting("ETRACE_MEMBERSHIP_EPOCH");
		if (!epoch)
			return ncclInvalidArgument;
		auto state = std::make_unique<Context>(id, epoch, rank, n);
		*mask = ncclProfileGroupApi | ncclProfileCollApi | ncclProfileP2pApi | ncclProfileGroup |
		        ncclProfileColl | ncclProfileP2p | ncclProfileProxyOp | ncclProfileProxyStep |
		        ncclProfileKernelCh | ncclProfileNetPlugin;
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
		r.when = r.submitted = unix_ns();
		r.epoch = state.epoch;
		r.comm = state.comm;
		r.size = state.size;
		r.rank = state.rank;
		r.tid = gettid();
		r.peer = -1;
		r.count = event->collApi.count;
		r.root = event->collApi.root;
		r.api_fallback = true;
		r.bridge = current_operation();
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
		r.when = r.submitted = unix_ns();
		r.epoch = state.epoch;
		r.comm = state.comm;
		r.bridge = current_operation();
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
			n_channels = c.nChannels;
			valid = valid && copy(r.name, c.func) && copy(r.dtype, c.datatype);
		} else {
			const auto& p = event->p2p;
			r.peer = p.peer;
			r.count = p.count;
			n_channels = p.nChannels;
			valid = valid && p.peer >= 0 && p.peer < r.size && p.peer != r.rank && copy(r.name, p.func) &&
			        copy(r.dtype, p.datatype);
			if (valid) {
				std::string_view name(r.name);
				valid = name == "Send" || name == "Recv";
				r.sequence = state.sequences[p.peer * 2 + (name == "Recv")].fetch_add(1);
			}
		}
		if (valid && n_channels > std::numeric_limits<uint64_t>::digits) {
			r.channels_incomplete = true;
			state.events.push(r);
			return ncclSuccess;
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
						slot.host = HostProgress::active;
						slot.expected_channels = n_channels;
						slot.active_children = 0;
						slot.completed_channels = 0;
						slot.channel_conflict = false;
						slot.earliest_ready_ns = 0;
						slot.latest_complete_ns = 0;
						slot.peer_count = 0;
						slot.segment_count = 0;
						slot.peer_slot_overflow = false;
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
		const uint64_t now = unix_ns();
		std::lock_guard lock(task.mu);
		if (task.owner != &state)
			return ncclSuccess;
		// nChannels is a count. An operation can occupy non-contiguous physical channel IDs.
		if (ch >= task.kernels.size() || task.kernels[ch].active ||
		    (task.completed_channels & (uint64_t{1} << ch))) {
			task.channel_conflict = true;
			return ncclSuccess;
		}
		task.kernels[ch].active = true;
		++task.active_children;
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
		if (!op_slot.task)
			return ncclSuccess;
		auto& task = *op_slot.task;
		std::lock_guard lock(task.mu);
		if (!task.owner)
			return ncclSuccess;
		for (auto& step : task.steps) {
			if (!step.active) {
				step.task = &task;
				step.received = 0;
				step.bytes = 0;
				step.number = event->proxyStep.step;
				step.peer_index = op_slot.peer_index;
				step.is_send = op_slot.is_send;
				step.active = true;
				step.observed = false;
				step.receive = {};

				++task.active_children;
				*handle = &step;
				return ncclSuccess;
			}
		}
		task.peer_slot_overflow = true;
		return ncclSuccess;
	}

	if (event->type == ncclProfileNetPlugin && event->parentObj &&
	    static_cast<const HandleBase*>(event->parentObj)->kind == HandleKind::proxy_step &&
	    event->netPlugin.id == (NCCL_PROFILER_NET_TYPE_IB | NCCL_PROFILER_NET_IB_VER) && event->netPlugin.data) {
		const auto& ib = *static_cast<const ncclProfilerNetIbDescr_v1_t*>(event->netPlugin.data);
		auto& step = *static_cast<ProxyStepHandle*>(event->parentObj);
		if (ib.type != ncclProfileQp || ib.qp.qpNum <= 0 || ib.qp.device < 0 || !step.task)
			return ncclSuccess;
		auto& task = *step.task;
		std::lock_guard lock(task.mu);
		if (!step.active || step.is_send || step.number < 0 || task.owner != &state || !state.extended)
			return ncclSuccess;
		auto& pending = pending_receives();
		auto& batch = step.receive;
		PendingReceive* free = nullptr;
		for (auto& current : pending) {
			if (!current.ticket) {
				if (!free)
					free = &current;
			} else if (current.device == ib.qp.device && current.qp == static_cast<uint32_t>(ib.qp.qpNum) &&
			           current.wr == ib.qp.wr_id) {
				current = {};
				batch.ambiguous = true;
				return ncclSuccess;
			}
		}
		if (batch.ambiguous)
			return ncclSuccess;
		if (!free || batch.count == batch.tickets.size()) {
			batch.ambiguous = true;
			task.peer_slot_overflow = true;
			return ncclSuccess;
		}
		const auto& peer = task.peers[step.peer_index];
		const auto& record = task.event;
		const auto ticket = state.next_ticket.fetch_add(1, std::memory_order_relaxed);
		etrace_receive_tag tag{};
		const auto size =
		        std::snprintf(tag.value, sizeof(tag.value), "%llu:%u:%d:%d:%u:%d",
		                      static_cast<unsigned long long>(ticket), record.bridge.attempt, peer.peer,
		                      record.rank, static_cast<unsigned>(peer.channel), step.number);
		if (!ticket || size <= 0 || static_cast<size_t>(size) >= sizeof(tag.value)) {
			batch.ambiguous = true;
			return ncclSuccess;
		}
		tag.epoch = record.epoch;
		batch.tickets[batch.count++] = ticket;
		*free = {ib.qp.device, static_cast<uint32_t>(ib.qp.qpNum), ib.qp.wr_id, ticket, tag};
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
			if (slot.host != HostProgress::active || !slot.owner)
				return ncclSuccess;
			slot.host = HostProgress::stopping;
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
		try_finalize_task(slot, true);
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
				task.completed_channels |= uint64_t{1} << k.channel_id;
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
		TaskSlot& task = *step.task;
		{
			std::lock_guard lock(task.mu);
			if (!step.active)
				return ncclSuccess;
			for (uint8_t i = 0; i < step.receive.count; ++i) {
				auto ticket = step.receive.tickets[i];
				auto& claim = claimed_receive(ticket);
				if (claim == ticket) {
					claim = 0;
				} else {
					step.receive.ambiguous = true;
					for (auto& p : pending_receives())
						if (p.ticket == ticket)
							p = {};
				}
			}
			if (step.receive.ambiguous)
				step.receive = {};
			if (step.observed) {
				const auto when = step.received ? step.received : unix_ns();
				auto& peer = task.peers[step.peer_index];
				peer.ready_or_recv_ns = std::max(peer.ready_or_recv_ns, when);
				if (task.owner && task.owner->extended) {
					if (task.segment_count == task.segments.size() || step.number < 0)
						task.peer_slot_overflow = true;
					else
						task.segments[task.segment_count++] = {
						        when, step.number, step.peer_index, step.bytes, step.receive};
				}
			}
			step.active = false;
			--task.active_children;
		}
		try_finalize_task(task);
	}

	return ncclSuccess;
}

ncclResult_t update(void* handle, ncclProfilerEventState_v5_t state, ncclProfilerEventStateArgs_v5_t* args) noexcept {
	if (!handle)
		return ncclSuccess;
	const auto kind = static_cast<const HandleBase*>(handle)->kind;
	if (kind == HandleKind::proxy_step) {
		auto& step = *static_cast<ProxyStepHandle*>(handle);
		TaskSlot& task = *step.task;
		const uint64_t now = unix_ns();
		std::lock_guard lock(task.mu);
		if (!step.active)
			return ncclSuccess;
		auto* p = &task.peers[step.peer_index];
		if (step.is_send && state == ncclProfilerProxyStepSendWait) {
			step.observed = true;
			step.received = now;
			++p->steps;
			if (args)
				p->bytes += args->proxyStep.transSize;
			if (!p->ready_or_recv_ns)
				p->ready_or_recv_ns = now;
			task.note_ready_locked(now);
		} else if (!step.is_send &&
		           (state == ncclProfilerProxyStepRecvFlushWait || state == ncclProfilerProxyStepRecvGPUWait ||
		            state == ncclProfilerProxyStepRecvWait)) {
			step.observed = true;
			if (state == ncclProfilerProxyStepRecvWait) {
				++p->steps;
			} else {
				if (p->steps == 0)
					++p->steps;
				if (args && state == ncclProfilerProxyStepRecvFlushWait) {
					p->bytes += args->proxyStep.transSize;
					step.bytes = args->proxyStep.transSize;
				}
				step.received = now;
			}
		}
	} else if (kind == HandleKind::kernel_ch && state == ncclProfilerKernelChStop) {
		auto& k = *static_cast<KernelChHandle*>(handle);
		if (k.task) {
			const uint64_t now = unix_ns();
			std::lock_guard lock(k.task->mu);
			if (k.active)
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
				if (slot.peer_slot_overflow || slot.incomplete_channels_locked()) {
					Record gap{};
					gap.peer_slot_overflow = slot.peer_slot_overflow;
					gap.channels_incomplete = slot.incomplete_channels_locked();
					state->events.push(gap);
				} else {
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
__attribute__((visibility("default"))) int etrace_nccl_take_receive(int device, uint32_t qp, uint64_t wr,
                                                                    etrace_receive_tag* out) {
	if (!out)
		return -1;
	for (auto& pending : pending_receives()) {
		if (!pending.ticket || pending.device != device || pending.qp != qp || pending.wr != wr)
			continue;
		const auto entry = pending;
		pending = {};
		auto& claim = claimed_receive(entry.ticket);
		if (claim)
			return -1;
		claim = entry.ticket;
		*out = entry.tag;
		return 0;
	}
	// An unobserved intervening post must not leave a stale match for WR ID reuse.
	pending_receives().fill({});
	return -1;
}
__attribute__((visibility("default"))) int etrace_nccl_operation_begin(uint64_t token, uint32_t attempt) noexcept {
	auto& scope = current_operation();
	if (!token || scope.token)
		return -1;
	scope = {token, attempt};
	return 0;
}
__attribute__((visibility("default"))) int etrace_nccl_operation_end(uint64_t token) noexcept {
	auto& scope = current_operation();
	if (!token || scope.token != token)
		return -1;
	scope = {};
	return 0;
}
__attribute__((visibility("default"))) ncclProfiler_v5_t ncclProfiler_v5 = {"eTrace", init,   start,
                                                                            stop,     update, finalize};
}
