#include "agent/source/offcpu/gpu.h"

#include <array>
#include <charconv>
#include <set>

#include "symbol/elf.h"

namespace etrace::agent::offcpu::gpu {

namespace {

// kApis lists the CUDA driver and runtime calls that block the calling
// thread until GPU work completes. Each index + 1 is a BPF attach cookie.
constexpr std::array<std::string_view, 19> kApis = {
        "cuStreamSynchronize",
        "cuEventSynchronize",
        "cuCtxSynchronize",
        "cuMemcpy",
        "cuMemcpyDtoH",
        "cuMemcpyHtoD",
        "cuMemFree",
        "cuMemFreeHost",
        "cuMemHostAlloc",
        "cudaStreamSynchronize",
        "cudaEventSynchronize",
        "cudaDeviceSynchronize",
        "cudaMemcpy",
        "cudaFree",
        "cudaFreeHost",
        "cudaHostAlloc",
        "ibv_get_cq_event",
        "ibv_reg_mr",
        "ibv_reg_dmabuf_mr",
};

// What argument 0 of a sync call is, as in the BPF program.
constexpr uint64_t kArgStream = 1;
constexpr uint64_t kArgEvent = 2;

constexpr std::array<std::string_view, 7> kNcclOps = {
        "ncclAllReduce", "ncclBroadcast", "ncclReduce", "ncclAllGather", "ncclReduceScatter", "ncclSend", "ncclRecv",
};

// A null stream means PTDS only for per-thread entry points. Preserve the
// raw handle in events and carry this distinction separately in the cookie.
uint64_t stream_mode(std::string_view name) {
	return name.ends_with("_ptsz") || name.ends_with("_ptds") ? 1ULL << 16 : 0;
}

constexpr std::array<std::string_view, 5> kCreates = {"cudaStreamCreate", "cudaStreamCreateWithFlags",
                                                      "cudaStreamCreateWithPriority", "cuStreamCreate",
                                                      "cuStreamCreateWithPriority"};
constexpr std::array<std::string_view, 3> kEventCreates = {"cudaEventCreate", "cudaEventCreateWithFlags",
                                                           "cuEventCreate"};
constexpr uint64_t kCreateEvent = 2;
constexpr std::array<std::string_view, 4> kDestroys = {"cudaStreamDestroy", "cuStreamDestroy", "cudaEventDestroy",
                                                       "cuEventDestroy"};
constexpr std::array<std::string_view, 9> kContextCalls = {
        "cudaSetDevice", "cuCtxCreate",     "cuCtxSetCurrent",         "cuCtxPushCurrent", "cuCtxPopCurrent",
        "cuCtxDestroy",  "cudaDeviceReset", "cuDevicePrimaryCtxReset", "cuCtxGetCurrent"};

// Launch calls and their argument layout cookies, as in the BPF program.
struct Launch {
	std::string_view name;
	uint64_t layout;
};
constexpr std::array<Launch, 7> kLaunches = {{
        {"cuLaunchKernel", 1},
        {"cuLaunchKernelEx", 2},
        {"cudaLaunchKernel", 3},
        {"cudaLaunchKernelExC", 4},
        {"cuGraphLaunch", 5},
        {"cudaGraphLaunch", 6},
        {"__cudaLaunchKernel", 7},
}};

// Runtime launch layouts: these calls can call the driver themselves, so
// they also get a uretprobe that closes the launch scope.
constexpr uint64_t kLayoutCuda = 3;
constexpr uint64_t kLayoutCudaEx = 4;
constexpr uint64_t kLayoutCudaGraph = 6;
constexpr uint64_t kLayoutCudaHandle = 7;

constexpr std::array<std::string_view, 4> kEventRecords = {"cuEventRecord", "cuEventRecordWithFlags", "cudaEventRecord",
                                                           "cudaEventRecordWithFlags"};
constexpr std::array<std::string_view, 2> kStreamWaitEvents = {"cuStreamWaitEvent", "cudaStreamWaitEvent"};
constexpr std::array<std::string_view, 2> kFnLookups = {"cuModuleGetFunction", "cuLibraryGetKernel"};

// kVariants are the suffixes of versioned and per-thread default stream
// entry points exported next to a base call.
constexpr std::array<std::string_view, 8> kVariants = {"",      "_v2",   "_v3",      "_v4",
                                                       "_ptsz", "_ptds", "_v2_ptsz", "_v2_ptds"};

bool same_call(std::string_view base, std::string_view sym, bool variants) {
	if (!sym.starts_with(base)) {
		return false;
	}
	auto rest = sym.substr(base.size());
	if (rest.empty()) {
		return true;
	}
	if (!variants) {
		return false;
	}
	for (auto v : kVariants) {
		if (rest == v) {
			return true;
		}
	}
	return false;
}

// index returns the 1-based index of the call sym is a variant of, or 0.
template <size_t N>
uint8_t index(const std::array<std::string_view, N>& names, std::string_view sym, bool variants) {
	for (size_t i = 0; i < names.size(); i++) {
		if (same_call(names[i], sym, variants)) {
			return static_cast<uint8_t>(i + 1);
		}
	}
	return 0;
}

template <size_t N>
std::string_view name_of(const std::array<std::string_view, N>& names, uint8_t cookie) {
	return cookie >= 1 && cookie <= names.size() ? names[cookie - 1] : std::string_view();
}

}  // namespace

std::string_view api_name(uint8_t cookie) {
	return name_of(kApis, cookie);
}

std::string_view nccl_name(uint8_t cookie) {
	return name_of(kNcclOps, cookie);
}

uint64_t match_api(std::string_view sym) {
	uint8_t i = index(kApis, sym, true);
	if (i == 0) {
		return 0;
	}
	auto name = kApis[i - 1];
	uint64_t arg = 0;
	if (name.ends_with("StreamSynchronize")) {
		arg = kArgStream;
	} else if (name.ends_with("EventSynchronize")) {
		arg = kArgEvent;
	}
	return i | arg << 8 | stream_mode(sym);
}

uint8_t match_nccl(std::string_view sym) {
	if (sym == "ncclBcast") {
		return 2;
	}
	return index(kNcclOps, sym, false);
}

std::vector<uprobes::Probe> probes(const std::string& path) {
	std::vector<uprobes::Probe> out;
	std::set<uint64_t> seen;
	auto elf = symbol::ElfFile::open(path);
	for (const auto& s : elf->symbols(symbol::kShtDynsym)) {
		if (s.value == 0 || (s.info & 0xf) != symbol::kSttFunc || seen.contains(s.value)) {
			continue;
		}
		std::string name(s.name);
		if (auto api = match_api(name)) {
			out.push_back({kEnterProg, name, false, api});
			out.push_back({kExitProg, name, true, api});
		} else if (auto op = match_nccl(name)) {
			// Index of the stream parameter in each NCCL signature, in kNcclOps order.
			// Legacy 6-argument ncclBcast(buff, count, dtype, root, comm, stream) has stream at index 5.
			constexpr std::array<uint64_t, kNcclOps.size()> stream_arg = {6, 6, 7, 5, 6, 5, 5};
			const uint64_t sarg = (name == "ncclBcast") ? 5ULL : stream_arg[op - 1];
			out.push_back({kNcclProg, name, false, op | (sarg << 8)});
			out.push_back({kMarkerRetProg, name, true, op});
		} else if (auto action = index(kContextCalls, name, true)) {
			out.push_back({kContextProg, name, false, action});
			out.push_back({kContextRetProg, name, true, action});
		} else if (auto create = index(kCreates, name, true)) {
			out.push_back({kCreateProg, name, false, create == 1 ? 0ULL : 1ULL});
			out.push_back({kCreateRetProg, name, true, 0});
		} else if (auto event = index(kEventCreates, name, true)) {
			out.push_back({kCreateProg, name, false, kCreateEvent | (event == 1 ? 0ULL : 1ULL)});
			out.push_back({kCreateRetProg, name, true, kCreateEvent});
		} else if (auto destroy = index(kDestroys, name, true)) {
			out.push_back({kDestroyProg, name, false, destroy > 2 ? 1ULL : 0ULL});
			out.push_back({kMarkerRetProg, name, true, 0});
		} else if (index(kEventRecords, name, true)) {
			out.push_back({kEventRecordProg, name, false, stream_mode(name)});
			out.push_back({kMarkerRetProg, name, true, 0});
		} else if (index(kStreamWaitEvents, name, true)) {
			out.push_back({kStreamWaitProg, name, false, stream_mode(name)});
			out.push_back({kMarkerRetProg, name, true, 0});
		} else {
			continue;
		}
		seen.insert(s.value);
	}
	return out;
}

std::vector<uprobes::Probe> launch_probes(const std::string& path) {
	std::vector<uprobes::Probe> out;
	std::set<uint64_t> seen;
	auto elf = symbol::ElfFile::open(path);
	for (const auto& s : elf->symbols(symbol::kShtDynsym)) {
		if (s.value == 0 || (s.info & 0xf) != symbol::kSttFunc || seen.contains(s.value)) {
			continue;
		}
		std::string name(s.name);
		size_t before = out.size();
		for (const auto& l : kLaunches) {
			if (same_call(l.name, name, true)) {
				out.push_back({kLaunchProg, name, false, l.layout | stream_mode(name)});
				if (l.layout == kLayoutCuda || l.layout == kLayoutCudaEx ||
				    l.layout == kLayoutCudaGraph || l.layout == kLayoutCudaHandle) {
					out.push_back({kLaunchRetProg, name, true, 0});
				}
				break;
			}
		}
		if (index(kFnLookups, name, true) || name == "__cudaGetKernel") {
			out.push_back({kFnEnterProg, name, false, name == "__cudaGetKernel" ? 1ULL : 0ULL});
			out.push_back({kFnExitProg, name, true, 0});
		}
		if (out.size() != before) {
			seen.insert(s.value);
		}
	}
	return out;
}

std::string caller_kernel(std::string_view symbol) {
	// nvcc places the device mangling inside the host function identifier,
	// e.g. _Z29__device_stub__Z10short_tailyy. Never label an arbitrary caller.
	auto identifier = [](std::string_view s) -> std::string_view {
		size_t size = 0;
		auto [end, ec] = std::from_chars(s.data(), s.data() + s.size(), size);
		if (ec != std::errc() || size > static_cast<size_t>(s.data() + s.size() - end)) {
			return {};
		}
		return {end, size};
	};
	if (symbol.starts_with("_Z")) {
		symbol = identifier(symbol.substr(2));
	}
	constexpr std::string_view prefix = "__device_stub__Z";
	if (!symbol.starts_with(prefix)) {
		return {};
	}
	auto device = symbol.substr(prefix.size());
	auto name = identifier(device);
	if (name.empty()) {
		return {};
	}
	return std::string(name);
}

model::Stack frames(const Wait& w, const std::string& kernel_name) {
	model::Stack out;
	if (auto op = nccl_name(w.nccl_op); !op.empty()) {
		out.push_back(model::Frame{0, "waiting on " + std::string(op), kGpuModule, model::FrameKind::unknown});
	}
	switch (w.kernel_kind) {
		case kKernelStub:
			out.push_back(model::Frame{w.kernel, "", "", model::FrameKind::gpu_kernel});
			break;
		case kKernelCaller:
		case kKernelFunc:
			out.push_back(model::Frame{0, kernel_name.empty() ? "[unknown]" : kernel_name,
			                           model::kGpuKernelModule, model::FrameKind::gpu_kernel});
			break;
		case kKernelGraph:
			out.push_back(
			        model::Frame{0, "CUDA graph", model::kGpuKernelModule, model::FrameKind::gpu_kernel});
			break;
		default:
			break;
	}
	auto name = api_name(w.api);
	const char* mod = name.starts_with("ibv_") ? kRdmaModule : kGpuModule;
	out.push_back(model::Frame{0, name.empty() ? "unknown" : std::string(name), mod, model::FrameKind::unknown});
	return out;
}

}  // namespace etrace::agent::offcpu::gpu
