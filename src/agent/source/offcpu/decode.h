#pragma once

#include <cstdint>
#include <cstring>
#include <functional>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "agent/source/offcpu/options.h"
#include "model/model.h"

namespace etrace::agent::offcpu {

// The raw structs mirror the BPF program's map values byte for byte.

inline constexpr int kCommLen = 16;
inline constexpr int kMaxStackDepth = 64;
inline constexpr int kMaxPyStackDepth = 32;
inline constexpr uint8_t kBpfReasonPreempted = 1;
inline constexpr uint8_t kBpfReasonGpu = 2;

struct RawTrace {
	uint8_t trace_id[16];
	uint8_t span_id[8];
};

struct RawHop {
	uint32_t pid;
	uint32_t tgid;
	char comm[kCommLen];
	uint64_t wake_kstack;
	uint64_t wake_ustack;
	uint64_t wait_kstack;
	uint64_t wait_ustack;
	uint64_t wait_ns;
	RawTrace trace;
	uint8_t has_trace;
	uint8_t has_wait;
	uint8_t pad[6];
};
static_assert(sizeof(RawHop) == 96);

struct RawChain {
	uint32_t n;
	uint32_t pad;
	RawHop hops[kMaxHops];
};
static_assert(sizeof(RawChain) == 392);

struct RawKey {
	uint32_t pid;
	uint32_t tgid;
	uint64_t ustack;
	uint64_t kstack;
	uint64_t chain_id;
	char comm[kCommLen];
	uint8_t reason;
	uint8_t gpu_api;
	uint8_t gpu_op;
	uint8_t gpu_kernel_kind;
	uint8_t pad[4];
	uint64_t gpu_kernel;
	uint64_t py_stack;
};
static_assert(sizeof(RawKey) == 72);

struct RawVal {
	uint64_t total_ns;
	uint64_t count;
	uint64_t hop_wait_ns[kMaxHops];
};

struct RawEvent {
	uint64_t start_ns;
	uint64_t end_ns;
	uint32_t pid;
	uint32_t tgid;
	char comm[kCommLen];
	uint64_t kstack;
	uint64_t ustack;
	uint64_t py_stack;
	RawTrace trace;
	uint8_t reason;
	uint8_t gpu_api;
	uint8_t gpu_op;
	uint8_t gpu_kernel_kind;
	uint32_t birth_lo;
	uint64_t gpu_kernel;
	uint64_t gpu_stream;
	uint32_t gpu_launches;
	uint32_t birth_hi;
	RawChain chain;
};
static_assert(sizeof(RawEvent) == 512);

struct RawStart {
	uint64_t ts;
	uint32_t tgid;
	uint32_t pad0;
	uint64_t ustack;
	uint64_t kstack;
	uint64_t py_stack;
	RawTrace trace;
	uint8_t reason;
	uint8_t has_trace;
	uint8_t in_gpu;
	uint8_t sampled;
	uint8_t required;
	uint8_t pad[3];
};
static_assert(sizeof(RawStart) == 72);

struct RawStack {
	uint32_t len;
	uint32_t pad;
	uint64_t ips[kMaxStackDepth];
};

struct RawPyTStateCfg {
	uint64_t tstate_addr;
	uint64_t code_tag_mask;
	uint16_t tstate_frame_off;
	uint16_t cframe_frame_off;
	uint16_t frame_prev_off;
	uint16_t frame_code_off;
	uint16_t frame_owner_off;
	uint8_t frame_via_cframe;
	uint8_t pad[5];
};
static_assert(sizeof(RawPyTStateCfg) == 32);

struct RawPyProcCfg {
	uint64_t runtime_addr;
	uint64_t code_tag_mask;
	uint16_t interp_head_off;
	uint16_t tstate_head_off;
	uint16_t tstate_next_off;
	uint16_t tstate_tid_off;
	uint16_t pthread_tid_off;
	uint16_t tstate_frame_off;
	uint16_t cframe_frame_off;
	uint16_t frame_prev_off;
	uint16_t frame_code_off;
	uint16_t frame_owner_off;
	uint8_t frame_via_cframe;
	uint8_t pad[3];
};
static_assert(sizeof(RawPyProcCfg) == 40);

struct RawPyStack {
	uint32_t len;
	uint32_t pad;
	uint64_t codes[kMaxPyStackDepth];
};

// RawHandleKey and RawKernelName are the key and value of the kernel_names
// map: a CUDA driver function handle of a process and its name.
struct RawHandleKey {
	uint32_t tgid;
	uint32_t pad;
	uint64_t handle;
};

struct RawKernelName {
	char name[128];
};

// RawGpuWait mirrors struct gpu_wait, an open host-blocking CUDA call.
struct RawGpuWait {
	uint64_t context;
	uint64_t sequence;
	uint64_t owner;
	uint64_t event;
	uint64_t record;
	uint64_t mark_ts;
	uint64_t launch_ts;
	uint64_t ts;
	uint64_t sp;
	uint64_t ustack;
	uint64_t py_stack;
	uint64_t stream;
	uint64_t kernel;
	uint32_t launches;
	uint8_t kernel_kind;
	uint8_t nccl_op;
	uint8_t reserved[2];
	RawTrace trace;
	uint32_t tgid;
	uint8_t api;
	uint8_t depth;
	uint8_t has_trace;
	uint8_t has_chain;
	uint8_t sampled;
	uint8_t pad[7];
	RawChain chain;
};

// StackLookup returns the instruction pointers of a stack id, or an empty
// list when the id is unknown.
using StackLookup = std::function<const std::vector<uint64_t>&(uint64_t id)>;
// Resolve a driver handle or a CUDA 13 launch caller in the target process.
using KernelLookup = std::function<std::string(uint32_t tgid, uint64_t handle, uint8_t kind)>;
// Resolve an interned Python stack id for a process into leaf-first frames.
using PythonLookup = std::function<std::vector<model::Frame>(uint32_t tgid, uint64_t py_stack_id)>;

model::OffCPUReason reason(uint8_t r);
std::string cstr(const char* b, size_t n);

model::OffCPUSample to_sample(const RawKey& k, const RawVal& v, const RawChain* chain, const StackLookup& lookup,
                              const KernelLookup& kernels = {}, const PythonLookup& python = {});
std::vector<model::Hop> to_chain(const RawChain& c, const StackLookup& lookup);
// decode_event copies an event out of a ring buffer record; short records
// return nullopt.
std::optional<RawEvent> decode_event(std::span<const char> raw);
// to_event converts monotonic kernel timestamps to wall clock using the
// offset between CLOCK_REALTIME and CLOCK_MONOTONIC sampled by the caller.
model::OffCPUEvent to_event(const RawEvent& e, int64_t mono_to_wall, const StackLookup& lookup,
                            const KernelLookup& kernels = {}, const PythonLookup& python = {});
// to_blocked describes a thread that is still off-CPU: its wait started at
// the recorded time and has not ended, so end is the observation time and
// there is no wakeup chain yet.
model::OffCPUEvent to_blocked(const RawStart& st, uint32_t tid, const std::string& comm, uint64_t now_mono,
                              int64_t mono_to_wall, const StackLookup& lookup, const PythonLookup& python = {});
// An in-flight wait uses the same attribution snapshot as its completion.
model::OffCPUEvent to_gpu_blocked(const RawGpuWait& w, uint32_t tid, const std::string& comm, uint64_t now_mono,
                                  int64_t mono_to_wall, const StackLookup& lookup, const KernelLookup& kernels,
                                  const PythonLookup& python = {});
model::Stack join_stacks(const StackLookup& lookup, uint64_t kernel_id, uint64_t user_id);
std::vector<uint64_t> stack_ips(const RawStack& s);

}  // namespace etrace::agent::offcpu
