// SPDX-License-Identifier: GPL-2.0 OR BSD-2-Clause
#include <stdbool.h>
#include <linux/bpf.h>
#include <linux/types.h>
#include <bpf/bpf_helpers.h>
#include <bpf/bpf_tracing.h>
#include <bpf/bpf_core_read.h>
#include "rate_limit.h"
#include "sampling_decision.h"

#define TASK_COMM_LEN 16
#define MAX_STACK_DEPTH 64
#define MAX_PY_STACK_DEPTH 32
#define MAX_HOPS 4
#define TASK_RUNNING 0
#define TLS_MAGIC 0x45545243u
#define TLS_VERSION 1

#define REASON_BLOCKED 0
#define REASON_PREEMPTED 1
#define REASON_GPU 2

/* Indexes of the integer argument registers in pt_regs, and the offset of
 * the first stack argument from the stack pointer at function entry. */
#if defined(__TARGET_ARCH_x86)
#define UPROBE_ARG_REG(n) ((n) == 0 ? 14 : (n) == 1 ? 13 : (n) == 2 ? 12 : (n) == 3 ? 11 : (n) == 4 ? 9 : 8)
#define UPROBE_REG_ARGS 6
#define UPROBE_STACK_ARGS 8 /* above the return address */
#define UPROBE_SP 19
#define UPROBE_RC 10
#elif defined(__TARGET_ARCH_arm64)
#define UPROBE_ARG_REG(n) (n)
#define UPROBE_REG_ARGS 8
#define UPROBE_STACK_ARGS 0
#define UPROBE_SP 31
#define UPROBE_RC 0
#else
#error "unsupported target architecture"
#endif

#define NMI_MASK 0x00f00000
#define HARDIRQ_MASK 0x000f0000
#define SOFTIRQ_OFFSET 0x00000100

struct thread_info {
	__u64 preempt_count;
} __attribute__((preserve_access_index));

struct task_struct {
	struct thread_info thread_info;
	struct task_struct *group_leader;
	__u64 start_time;
	__u64 start_boottime;
	int pid;
	int tgid;
	char comm[TASK_COMM_LEN];
	unsigned int __state;
	void *mm;
} __attribute__((preserve_access_index));

struct task_struct___pre_5_14 {
	long state;
} __attribute__((preserve_access_index));

struct trace_ctx {
	__u8 trace_id[16];
	__u8 span_id[8];
};

struct user_tls {
	__u32 magic;
	__u32 version;
	__u64 seq;
	struct trace_ctx ctx;
};

struct tls_ref {
	__u64 addr;
	__u32 tgid;
	__u32 _pad;
};

struct hop {
	__u32 pid;
	__u32 tgid;
	char comm[TASK_COMM_LEN];
	__u64 wake_kstack;
	__u64 wake_ustack;
	__u64 wait_kstack;
	__u64 wait_ustack;
	__u64 wait_ns;
	struct trace_ctx trace;
	__u8 has_trace;
	__u8 has_wait;
	__u8 _pad[6];
};

struct chain {
	__u32 n;
	__u32 _pad;
	struct hop hops[MAX_HOPS];
};

struct stack {
	__u32 len;
	__u32 _pad;
	__u64 ips[MAX_STACK_DEPTH];
};

#define PY_FRAME_OWNED_BY_CSTACK 3

/* Per-thread CPython PyThreadState descriptor populated by user space or
 * discovered dynamically in BPF from py_procs for newly spawned threads. */
struct py_tstate_cfg {
	__u64 tstate_addr;
	__u64 code_tag_mask;
	__u16 tstate_frame_off;
	__u16 cframe_frame_off;
	__u16 frame_prev_off;
	__u16 frame_code_off;
	__u16 frame_owner_off;
	__u8 frame_via_cframe;
	__u8 _pad[5];
};
_Static_assert(sizeof(struct py_tstate_cfg) == 32, "py_tstate_cfg ABI");

/* Per-process CPython _PyRuntime descriptor allowing BPF to resolve newly
 * spawned worker threads before the next userspace /proc scan. */
struct py_proc_cfg {
	__u64 runtime_addr;
	__u64 code_tag_mask;
	__u16 interp_head_off;
	__u16 tstate_head_off;
	__u16 tstate_next_off;
	__u16 tstate_tid_off;
	__u16 pthread_tid_off;
	__u16 tstate_frame_off;
	__u16 cframe_frame_off;
	__u16 frame_prev_off;
	__u16 frame_code_off;
	__u16 frame_owner_off;
	__u8 frame_via_cframe;
	__u8 _pad[3];
};
_Static_assert(sizeof(struct py_proc_cfg) == 40, "py_proc_cfg ABI");

struct py_stack {
	__u32 len;
	__u32 _pad;
	__u64 codes[MAX_PY_STACK_DEPTH];
};

struct start_rec {
	__u64 ts;
	__u32 tgid;
	__u32 _pad0;
	__u64 ustack;
	__u64 kstack;
	__u64 py_stack;
	struct trace_ctx trace;
	__u8 reason;
	__u8 has_trace;
	__u8 in_gpu;
	__u8 sampled;
	__u8 required;
	__u8 _pad[3];
};

/* A thread inside a host-blocking CUDA call. Off-CPU intervals that start
 * while it is set are folded into the GPU wait instead of being counted on
 * their own. Snapshot attribution on entry so blocked() and completed waits
 * see the same launch even if another thread submits or re-records an event. */
struct gpu_wait {
	__u64 context;
	__u64 sequence;
	__u64 owner;
	__u64 event;
	__u64 record;
	__u64 mark_ts;
	__u64 launch_ts;
	__u64 ts;
	__u64 sp;
	__u64 ustack;
	__u64 py_stack;
	__u64 stream;
	__u64 kernel;
	__u32 launches;
	__u8 kernel_kind;
	__u8 nccl_op;
	__u8 _reserved[2];
	struct trace_ctx trace;
	__u32 tgid;
	__u8 api;
	__u8 depth;
	__u8 has_trace;
	__u8 has_chain;
	__u8 sampled;
	__u8 _pad[7];
	struct chain chain;
};

/* Sync attach cookies carry the API index in bits 0-7 and what argument 0
 * is in bits 8-15. Bit 16 selects the per-thread null stream ABI. */
#define GPU_PTDS (1ULL << 16)
#define GPU_CREATE_HAS_FLAGS 1
#define GPU_CREATE_EVENT 2
#define CUDA_EVENT_INTERPROCESS 4
#define GPU_ARG_NONE 0
#define GPU_ARG_STREAM 1
#define GPU_ARG_EVENT 2

/* Launch attach cookies select the argument layout of the launch call. */
#define LAUNCH_CU 1	  /* cuLaunchKernel(f, grid x3, block x3, shmem, stream, ...) */
#define LAUNCH_CU_EX 2	  /* cuLaunchKernelEx(config, f, ...) */
#define LAUNCH_CUDA 3	  /* cudaLaunchKernel(stub, dim3 grid, dim3 block, args, shmem, stream) */
#define LAUNCH_CUDA_EX 4  /* cudaLaunchKernelExC(config, stub, args) */
#define LAUNCH_CU_GRAPH 5  /* cuGraphLaunch(exec, stream) */
#define LAUNCH_CUDA_GRAPH 6  /* cudaGraphLaunch(exec, stream) */
#define LAUNCH_CUDA_HANDLE 7 /* __cudaLaunchKernel(cudaKernel_t, dim3, dim3, args, shmem, stream) */
#define LAUNCH_CONFIG_STREAM 32 /* offset of the stream in both launch configs */

/* What a recorded kernel identifier is. A runtime stub is the host address
 * of the __global__ function and symbolizes to the kernel name; a driver
 * function handle is named through fn_names. */
#define KERNEL_STUB 1
#define KERNEL_FUNC 2
#define KERNEL_GRAPH 3
#define KERNEL_CALLER 4

/* A runtime launch calls the driver itself. The launch entry probe opens a
 * scope in the calling thread and the matching uretprobe closes it; a driver
 * launch inside that scope is the runtime's own call and is not counted
 * again. The timeout only guards a probe that never returns (a thread that
 * dies inside the call, a tail call that skips the return probe). */
#define LAUNCH_SCOPE_TIMEOUT_NS 1000000000ULL

#define KERNEL_NAME_LEN 128

/* The last kernel queued on a stream or in a context, and how many were
 * queued since the last wait on it. */
struct launch {
	__u64 kernel;
	__u64 ts;
	__u64 count;
	__u8 kind;
	__u8 _pad[7];
};

/* Per-thread nesting of runtime launches, see LAUNCH_SCOPE_TIMEOUT_NS. */
struct launch_scope {
	__u32 depth;
	__u32 _pad;
	__u64 ts;
};

struct handle_key {
	__u32 tgid;
	__u32 owner; /* Nonzero only for a per-thread default stream. */
	__u64 handle;
};

struct kernel_name {
	char name[KERNEL_NAME_LEN];
};

struct fn_lookup {
	__u64 out;
	__u64 name;
	__u64 stub;
};

struct gpu_key {
	__u64 context;
	__u64 owner;
	__u64 handle;
};

struct stream_lifetime {
	__u64 cookie;
	__u8 blocking;
	__u8 _pad[7];
};

struct create_slot {
	__u32 tid;
	__u32 event;
};

struct gpu_create {
	__u64 out;
	__u32 flags;
	__u32 depth;
	__u64 context;
	__u64 sequence;
};

struct nccl_mark {
	__u64 ts;
	__u64 comm;
	__u8 op;
	__u8 _pad[7];
};

struct event_binding {
	__u64 stream;
	__u64 ts;
	__u64 owner;
	struct nccl_mark mark;
	struct launch launch;
};

enum marker_action {
	SUBMIT_NCCL = 1,
	RECORD_EVENT,
	STREAM_GATE,
	DESTROY_STREAM,
	DESTROY_EVENT,
};

struct marker_slot {
	__u32 tid;
	__u32 nccl;
};

struct marker_call {
	struct gpu_key key;
	struct event_binding binding;
	__u64 sp;
	__u64 sequence;
	__u32 action;
	__u32 depth;
};

struct last_wait {
	__u64 start;
	__u64 end;
	__u64 kstack;
	__u64 ustack;
	struct chain chain;
};

struct offcpu_key {
	__u32 pid;
	__u32 tgid;
	__u64 ustack;
	__u64 kstack;
	__u64 chain_id;
	char comm[TASK_COMM_LEN];
	__u8 reason;
	__u8 gpu_api;
	__u8 gpu_op;
	__u8 gpu_kernel_kind;
	__u8 _pad[4];
	__u64 gpu_kernel;
	__u64 py_stack;
};

struct offcpu_val {
	__u64 total_ns;
	__u64 count;
	__u64 hop_wait_ns[MAX_HOPS];
};

struct event {
	__u64 start_ns;
	__u64 end_ns;
	__u32 pid;
	__u32 tgid;
	char comm[TASK_COMM_LEN];
	__u64 kstack;
	__u64 ustack;
	__u64 py_stack;
	struct trace_ctx trace;
	__u8 reason;
	__u8 gpu_api;
	__u8 gpu_op;
	__u8 gpu_kernel_kind;
	__u32 birth_lo;
	__u64 gpu_kernel;
	__u64 gpu_stream;
	__u32 gpu_launches;
	__u32 birth_hi;
	struct chain chain;
};

const volatile __u32 target_tgid = 0;
const volatile __u64 target_birth_ns = 0;
const volatile __u64 target_tick_ns = 0;
const volatile __u32 stack_rate = 0;
const volatile __u32 trace_rate = 0;
const volatile __u64 min_block_ns = 1000000;
const volatile __u64 max_block_ns = 0xffffffffffffffffULL;
const volatile __u8 include_preempted = 0;
const volatile __u8 capture_user_stacks = 1;
const volatile __u8 emit_traced_events = 1;
const volatile __u64 slow_event_ns = 0;
const volatile __u32 chain_depth = MAX_HOPS;
const volatile __u64 gpu_min_wait_ns = 1000000;
const volatile __u8 cheap_target_filter = 1;
const volatile __u8 details_enabled = 1;
const volatile __u8 key_facts_required = 0;
const volatile __u8 gpu_enabled = 1;
const volatile __u8 tls_enabled = 1;

#define GPU_WAIT_TIMEOUT_NS 60000000000ULL

#define DEFINE_MAP(_name, _type, _key, _value, _max)	\
	struct {					\
		__uint(type, _type);			\
		__uint(max_entries, _max);		\
		__type(key, _key);			\
		__type(value, _value);			\
	} _name SEC(".maps")

/* Per-CPU LRU freelists avoid the global LRU spinlock under multi-core load. */
#define DEFINE_LRU_MAP(_name, _key, _value, _max)	\
	struct {					\
		__uint(type, BPF_MAP_TYPE_LRU_HASH);	\
		__uint(map_flags, BPF_F_NO_COMMON_LRU);	\
		__uint(max_entries, _max);		\
		__type(key, _key);			\
		__type(value, _value);			\
	} _name SEC(".maps")

#ifdef ETRACE_TASK_STORAGE
/* Per-thread wait state in task local storage (Linux 5.15 for uprobes): one
 * pointer walk from the task instead of a hashed lookup and global LRU
 * bookkeeping per context switch, and the kernel frees it with the task.
 *
 * start is written by the thread switching out and read by sched_waking on
 * the waker's CPU, which can run while the wakee is still on its way into
 * schedule(). start_seq is a sequence count around every change of start or
 * has_start; readers retry nothing and treat an odd or changed count as no
 * start, as the hash map did when the entry was absent. The fetching atomics
 * are fully ordered on every JIT, which is what the protocol relies on. wake
 * is only written by sched_waking under the wakee's pi_lock and consumed
 * after the wakee is enqueued; last and tls are touched by their own thread. */
struct task_hot {
	struct start_rec start;
	struct last_wait last;
	struct chain wake;
	struct tls_ref tls;
	__u32 start_seq;
	__u8 has_start;
	__u8 has_last;
	__u8 has_wake;
	__u8 has_tls;
};

/* An open host-blocking CUDA call of the thread. */
struct task_gpu {
	struct gpu_wait wait;
	__u8 open;
	__u8 _pad[7];
};

struct {
	__uint(type, BPF_MAP_TYPE_TASK_STORAGE);
	__uint(map_flags, BPF_F_NO_PREALLOC);
	__type(key, int);
	__type(value, struct task_hot);
} task_hot SEC(".maps");

struct {
	__uint(type, BPF_MAP_TYPE_TASK_STORAGE);
	__uint(map_flags, BPF_F_NO_PREALLOC);
	__type(key, int);
	__type(value, struct task_gpu);
} task_gpu SEC(".maps");
#else
DEFINE_LRU_MAP(starts, __u32, struct start_rec, 65536);
DEFINE_LRU_MAP(wakes, __u32, struct chain, 16384);
DEFINE_LRU_MAP(last_waits, __u32, struct last_wait, 16384);
DEFINE_LRU_MAP(tls_reg, __u32, struct tls_ref, 65536);
DEFINE_MAP(scratch_chain, BPF_MAP_TYPE_PERCPU_ARRAY, __u32, struct chain, 1);
DEFINE_MAP(scratch_wait, BPF_MAP_TYPE_PERCPU_ARRAY, __u32, struct last_wait, 1);
DEFINE_MAP(scratch_gpu, BPF_MAP_TYPE_PERCPU_ARRAY, __u32, struct gpu_wait, 1);
DEFINE_MAP(gpu_waits, BPF_MAP_TYPE_HASH, __u32, struct gpu_wait, 4096);
#endif
DEFINE_LRU_MAP(stacks, __u64, struct stack, 32768);
DEFINE_LRU_MAP(py_stacks, __u64, struct py_stack, 16384);
DEFINE_LRU_MAP(py_tstates, __u32, struct py_tstate_cfg, 16384);
DEFINE_LRU_MAP(py_procs, __u32, struct py_proc_cfg, 1024);
DEFINE_LRU_MAP(chains, __u64, struct chain, 16384);
DEFINE_MAP(counts_0, BPF_MAP_TYPE_PERCPU_HASH, struct offcpu_key, struct offcpu_val, 65536);
DEFINE_MAP(counts_1, BPF_MAP_TYPE_PERCPU_HASH, struct offcpu_key, struct offcpu_val, 65536);
DEFINE_MAP(scratch_stack, BPF_MAP_TYPE_PERCPU_ARRAY, __u32, struct stack, 1);
DEFINE_MAP(scratch_py_stack, BPF_MAP_TYPE_PERCPU_ARRAY, __u32, struct py_stack, 1);
/* Identity and consumption maps must expose capacity failures, never silently evict an outstanding wait. */
DEFINE_MAP(nccl_marks, BPF_MAP_TYPE_HASH, struct gpu_key, struct nccl_mark, 16384);
DEFINE_MAP(context_marks, BPF_MAP_TYPE_HASH, __u64, struct nccl_mark, 8192);
DEFINE_MAP(marker_calls, BPF_MAP_TYPE_HASH, struct marker_slot, struct marker_call, 4096);
DEFINE_MAP(gpu_creates, BPF_MAP_TYPE_HASH, struct create_slot, struct gpu_create, 4096);
DEFINE_MAP(stream_lifetimes, BPF_MAP_TYPE_HASH, struct gpu_key, struct stream_lifetime, 16384);
DEFINE_MAP(runtime_stubs, BPF_MAP_TYPE_LRU_HASH, struct gpu_key, __u64, 16384);
DEFINE_MAP(driver_functions, BPF_MAP_TYPE_LRU_HASH, struct gpu_key, __u64, 16384);
DEFINE_MAP(stream_launches, BPF_MAP_TYPE_HASH, struct gpu_key, struct launch, 16384);
DEFINE_MAP(context_launches, BPF_MAP_TYPE_HASH, __u64, struct launch, 8192);
DEFINE_MAP(event_streams, BPF_MAP_TYPE_HASH, struct gpu_key, struct event_binding, 16384);
DEFINE_MAP(fn_lookups, BPF_MAP_TYPE_LRU_HASH, __u32, struct fn_lookup, 4096);
DEFINE_LRU_MAP(kernel_names, struct handle_key, struct kernel_name, 16384);
DEFINE_MAP(launch_hits, BPF_MAP_TYPE_PERCPU_ARRAY, __u32, __u64, 1);
DEFINE_LRU_MAP(launch_scope, __u32, struct launch_scope, 65536);
DEFINE_MAP(drops, BPF_MAP_TYPE_PERCPU_ARRAY, __u32, __u64, 8);
DEFINE_MAP(sample_drops, BPF_MAP_TYPE_PERCPU_ARRAY, __u32, __u64, 1);
DEFINE_MAP(traffic, BPF_MAP_TYPE_PERCPU_ARRAY, __u32, __u64, TRAFFIC_COUNT);
DEFINE_MAP(stack_slots, BPF_MAP_TYPE_ARRAY, __u32, __u64, 2);
DEFINE_MAP(sample_percent, BPF_MAP_TYPE_ARRAY, __u32, __u32, 1);
DEFINE_MAP(generation, BPF_MAP_TYPE_ARRAY, __u32, __u32, 1);

struct {
	__uint(type, BPF_MAP_TYPE_RINGBUF);
	__uint(max_entries, 8 << 20);
} events SEC(".maps");

enum drop_reason {
	DROP_STACK = 0,
	DROP_COUNTS = 1,
	DROP_START = 2,
	DROP_WAKE = 3,
	DROP_EVENT = 4,
	DROP_CHAIN = 5,
	DROP_GPU = 6,
	DROP_GPU_IDENTITY = 7,
};

static __always_inline void record_drop(__u32 reason)
{
	__u64 *v = bpf_map_lookup_elem(&drops, &reason);
	if (v)
		(*v)++;
}

#if defined(__TARGET_ARCH_x86)
struct pcpu_hot {
	int preempt_count;
} __attribute__((preserve_access_index));

extern void __per_cpu_offset __ksym __weak;
extern void __preempt_count __ksym __weak;
extern void pcpu_hot __ksym __weak;

static __always_inline __u32 preempt_count(void)
{
	__u64 base = (__u64)&__per_cpu_offset;
	__u64 addr = (__u64)&__preempt_count;
	__u64 off;
	int pc;

	if (!base)
		return 0;
	if (!addr && (__u64)&pcpu_hot && bpf_core_type_exists(struct pcpu_hot))
		addr = (__u64)&pcpu_hot + bpf_core_field_offset(struct pcpu_hot, preempt_count);
	if (!addr)
		return 0;
	if (bpf_probe_read_kernel(&off, sizeof(off), (void *)(base + (__u64)bpf_get_smp_processor_id() * 8)))
		return 0;
	if (bpf_probe_read_kernel(&pc, sizeof(pc), (void *)(addr + off)))
		return 0;
	return pc;
}
#else
static __always_inline __u32 preempt_count(void)
{
	struct task_struct *t = (void *)bpf_get_current_task_btf();
	return (__u32)BPF_CORE_READ(t, thread_info.preempt_count);
}
#endif

static __always_inline bool wanted(struct task_struct *t)
{
	if (t->pid == 0)
		return false;
	if (!target_tgid)
		return true;
	if ((__u32)t->tgid != target_tgid)
		return false;
	if (!target_birth_ns)
		return true;
	__u64 birth = BPF_CORE_READ(t, group_leader, start_boottime);
	return birth >= target_birth_ns && birth - target_birth_ns < target_tick_ns;
}

static __always_inline long task_state(struct task_struct *t)
{
	struct task_struct___pre_5_14 *old = (void *)t;

	if (bpf_core_field_exists(t->__state))
		return BPF_CORE_READ(t, __state);
	return BPF_CORE_READ(old, state);
}

static __always_inline __u64 mix(__u64 h, __u64 v)
{
	h ^= v;
	h *= 0x100000001b3ULL;
	return h;
}

static __always_inline void count_traffic(__u32 slot)
{
	__u64 *v = bpf_map_lookup_elem(&traffic, &slot);
	if (v)
		(*v)++;
}

static __always_inline bool sample_now(__u32 pid, __u64 now)
{
	__u32 zero = 0;
	__u32 *percent = bpf_map_lookup_elem(&sample_percent, &zero);
	if (!percent || *percent >= 100)
		return true;
	return mix(now, (__u64)pid) % 100 < *percent;
}

static __always_inline struct offcpu_sample_decision decide_wait(__u32 tid, __u64 now, bool traced)
{
	if (traced)
		count_traffic(TRACE_PRESENT);
	if (!details_enabled) {
		struct offcpu_sample_decision disabled = {key_facts_required, 0, 0};
		return disabled;
	}
	bool normal_ok = traced ? false : sample_now(tid, now);
	if (!traced && !normal_ok) {
		struct offcpu_sample_decision skipped = {key_facts_required, 0, 0};
		return skipped;
	}
	__u32 rate = traced ? trace_rate : stack_rate;
	if (!rate) {
		struct offcpu_sample_decision unlimited = {key_facts_required, 1, 0};
		return unlimited;
	}
	__u32 idx = traced ? 1 : 0;
	__u64 *slot = bpf_map_lookup_elem(&stack_slots, &idx);
	struct offcpu_sample_decision dec = offcpu_decide_sampling(
		key_facts_required, traced ? 1 : 0, normal_ok ? 1 : 0,
		details_enabled, now, stack_rate, trace_rate,
		traced ? NULL : slot, traced ? slot : NULL);
	if (dec.throttled)
		count_traffic(traced ? TRACE_THROTTLED : STACK_THROTTLED);
	return dec;
}

static __always_inline bool sample_wait(__u32 tid, __u64 now, bool traced)
{
	return decide_wait(tid, now, traced).stack != 0;
}

static __always_inline void record_sample_drop(void)
{
	__u32 zero = 0;
	__u64 *v = bpf_map_lookup_elem(&sample_drops, &zero);
	if (v)
		(*v)++;
}

/* Stores the stack held in the per-CPU scratch slot under its content hash. */
static __always_inline __u64 intern_stack(struct stack *s, __u64 flags)
{
	__u64 h = 0xcbf29ce484222325ULL;
	for (int i = 0; i < MAX_STACK_DEPTH; i++) {
		if (i >= s->len)
			break;
		h = mix(h, s->ips[i]);
	}
	h = mix(h, flags);
	if (h == 0)
		h = 1;

	/* Most stacks repeat. An insert over an existing LRU key still pops and
	 * returns a free node and copies the whole stack, so look first. */
	if (bpf_map_lookup_elem(&stacks, &h))
		return h;
	if (bpf_map_update_elem(&stacks, &h, s, BPF_NOEXIST) && !bpf_map_lookup_elem(&stacks, &h)) {
		record_drop(DROP_STACK);
		return 0;
	}
	return h;
}

static __always_inline __u64 capture_stack(void *ctx, __u64 flags)
{
	__u32 zero = 0;
	struct stack *s = bpf_map_lookup_elem(&scratch_stack, &zero);
	if (!s)
		return 0;

	long n = bpf_get_stack(ctx, s->ips, sizeof(s->ips), flags);
	if (n <= 0)
		return 0;
	s->len = n / sizeof(__u64);
	return intern_stack(s, flags);
}

struct py_walk_state {
	struct py_tstate_cfg *cfg;
	struct py_stack *ps;
	__u64 frame;
	__u64 hash;
	__u32 len;
};

static __always_inline long py_walk_one(struct py_walk_state *st)
{
	if (!st->frame)
		return 1;
	__u64 code = 0, prev = 0;
	if (bpf_probe_read_user(&code, sizeof(code), (void *)(st->frame + st->cfg->frame_code_off)) ||
	    bpf_probe_read_user(&prev, sizeof(prev), (void *)(st->frame + st->cfg->frame_prev_off)))
		return 1;
	if (st->cfg->frame_owner_off) {
		__u8 owner = 0;
		if (!bpf_probe_read_user(&owner, sizeof(owner), (void *)(st->frame + st->cfg->frame_owner_off)) &&
		    owner == PY_FRAME_OWNED_BY_CSTACK)
			code = 0;
	}
	code &= ~st->cfg->code_tag_mask;
	if (code) {
		st->ps->codes[st->len & (MAX_PY_STACK_DEPTH - 1)] = code;
		st->hash = mix(st->hash, code);
		st->len++;
	}
	if (prev == st->frame)
		return 1;
	st->frame = prev;
	return 0;
}

#ifdef ETRACE_DWARF_UNWIND
static long py_walk_step(__u32 i, void *arg)
{
	(void)i;
	return py_walk_one(arg);
}
#endif

/* Discovers PyThreadState* for newly spawned threads directly from _PyRuntime
 * (CPython prepends new thread states at threads.head) and caches it in py_tstates. */
__noinline int resolve_py_tstate(__u32 tid)
{
	__u32 tgid = (__u32)(bpf_get_current_pid_tgid() >> 32);
	struct py_proc_cfg *proc = bpf_map_lookup_elem(&py_procs, &tgid);
	if (!proc || !proc->runtime_addr)
		return 0;

	__u64 interp = 0;
	if (bpf_probe_read_user(&interp, sizeof(interp), (void *)(proc->runtime_addr + proc->interp_head_off)) ||
	    !interp)
		return 0;

	__u64 ts = 0;
	if (bpf_probe_read_user(&ts, sizeof(ts), (void *)(interp + proc->tstate_head_off)) || !ts)
		return 0;

	for (int i = 0; i < 8; i++) {
		if (!ts)
			break;
		__u64 raw_tid = 0;
		if (bpf_probe_read_user(&raw_tid, sizeof(raw_tid), (void *)(ts + proc->tstate_tid_off)))
			break;
		__u32 candidate = 0;
		if (raw_tid > 0 && raw_tid <= 0xffffffffULL) {
			candidate = (__u32)raw_tid;
		} else if (raw_tid > 0xffffffffULL && proc->pthread_tid_off) {
			__u32 pt_tid = 0;
			if (!bpf_probe_read_user(&pt_tid, sizeof(pt_tid), (void *)(raw_tid + proc->pthread_tid_off)) &&
			    pt_tid > 0 && pt_tid <= 0x7fffffffU)
				candidate = pt_tid;
		}
		if (candidate == tid) {
			struct py_tstate_cfg cfg = {
				.tstate_addr = ts,
				.code_tag_mask = proc->code_tag_mask,
				.tstate_frame_off = proc->tstate_frame_off,
				.cframe_frame_off = proc->cframe_frame_off,
				.frame_prev_off = proc->frame_prev_off,
				.frame_code_off = proc->frame_code_off,
				.frame_owner_off = proc->frame_owner_off,
				.frame_via_cframe = proc->frame_via_cframe,
			};
			bpf_map_update_elem(&py_tstates, &tid, &cfg, BPF_ANY);
			return 1;
		}
		__u64 next = 0;
		if (bpf_probe_read_user(&next, sizeof(next), (void *)(ts + proc->tstate_next_off)) || next == ts)
			break;
		ts = next;
	}
	return 0;
}

/* Walks CPython _PyInterpreterFrame->previous pointers for registered Python
 * threads and interns the PyCodeObject* list in py_stacks. Global __noinline
 * keeps verifier state exploration independent of callers (on_block / on_gpu_enter). */
__noinline __u64 capture_py_stack(__u32 tid)
{
	struct py_tstate_cfg *cfg = bpf_map_lookup_elem(&py_tstates, &tid);
	if (!cfg) {
		if (!resolve_py_tstate(tid))
			return 0;
		cfg = bpf_map_lookup_elem(&py_tstates, &tid);
	}
	if (!cfg || !cfg->tstate_addr)
		return 0;

	__u64 frame = 0;
	if (cfg->frame_via_cframe) {
		__u64 cframe = 0;
		if (bpf_probe_read_user(&cframe, sizeof(cframe), (void *)(cfg->tstate_addr + cfg->tstate_frame_off)) ||
		    !cframe)
			return 0;
		if (bpf_probe_read_user(&frame, sizeof(frame), (void *)(cframe + cfg->cframe_frame_off)) || !frame)
			return 0;
	} else {
		if (bpf_probe_read_user(&frame, sizeof(frame), (void *)(cfg->tstate_addr + cfg->tstate_frame_off)) ||
		    !frame)
			return 0;
	}

	__u32 zero = 0;
	struct py_stack *ps = bpf_map_lookup_elem(&scratch_py_stack, &zero);
	if (!ps)
		return 0;

	struct py_walk_state st = {
		.cfg = cfg,
		.ps = ps,
		.frame = frame,
		.hash = 0xcbf29ce484222325ULL,
		.len = 0,
	};
#ifdef ETRACE_DWARF_UNWIND
	bpf_loop(MAX_PY_STACK_DEPTH, py_walk_step, &st, 0);
#else
	/* Older kernels without bpf_loop verify each iteration explicitly; 8
	 * frames keeps verifier states bounded while covering the hot call path. */
	for (int i = 0; i < 8; i++) {
		if (py_walk_one(&st))
			break;
	}
#endif
	if (st.len == 0)
		return 0;
	ps->len = st.len;
	__u64 h = st.hash ? st.hash : 1;
	if (bpf_map_lookup_elem(&py_stacks, &h))
		return h;
	if (bpf_map_update_elem(&py_stacks, &h, ps, BPF_NOEXIST) && !bpf_map_lookup_elem(&py_stacks, &h)) {
		record_drop(DROP_STACK);
		return 0;
	}
	return h;
}

#ifdef ETRACE_DWARF_UNWIND
/* User stack walker driven by .eh_frame tables that user space loads into
 * unwind_rows. Frames without table coverage fall back to frame pointers, so
 * the result is never worse than bpf_get_stack. Needs bpf_loop (5.17) and
 * bpf_task_pt_regs (5.15); the agent loads this object only where available. */

#define MAX_UNWIND_MAPPINGS 64
#define MAPPING_SEARCH_STEPS 7
#define ROW_SEARCH_STEPS 24

#define CFA_NONE 0
#define CFA_SP 1
#define CFA_FP 2

#define RULE_SAME 0
#define RULE_OFFSET 1
#define RULE_UNDEFINED 2

#if defined(__TARGET_ARCH_arm64)
/* Clears pointer authentication bits; user addresses fit in 48 bits. */
#define STRIP_RA(ra) ((ra) & 0x0000ffffffffffffULL)
#else
#define STRIP_RA(ra) (ra)
#endif

struct unwind_row {
	__u64 pc;
	__s16 cfa_offset;
	__s16 fp_offset;
	__s16 ra_offset;
	__u8 cfa;
	__u8 rules; /* fp rule in bits 0-3, return address rule in bits 4-7 */
};

/* One executable mapping. ELF virtual address = pc - bias. A mapping with
 * row_cnt 0 is known but has no table and is walked with frame pointers. */
struct unwind_mapping {
	__u64 start;
	__u64 end;
	__u64 bias;
	__u32 row_off;
	__u32 row_cnt;
};

struct proc_unwind {
	__u32 n;
	__u32 _pad;
	struct unwind_mapping maps[MAX_UNWIND_MAPPINGS];
};

struct unwind_state {
	__u64 pc;
	__u64 sp;
	__u64 fp;
	__u64 lr;
	__u32 tgid;
	__u32 len;
	__u32 limit;
	__u8 missed;
	__u8 _pad[3];
};

#define UNWIND_MODE_DWARF 0
#define UNWIND_MODE_FRAME_POINTER 1

struct unwind_config {
	__u32 depth;
	__u32 mode;
};

#if defined(__TARGET_ARCH_x86)
struct pt_regs___user {
	unsigned long bp;
	unsigned long sp;
	unsigned long ip;
} __attribute__((preserve_access_index));
#else
struct pt_regs___user {
	__u64 regs[31];
	__u64 sp;
	__u64 pc;
} __attribute__((preserve_access_index));
#endif

/* Max entries are sized by the agent before load. */
DEFINE_MAP(unwind_rows, BPF_MAP_TYPE_ARRAY, __u32, struct unwind_row, 1);
DEFINE_MAP(unwind_miss, BPF_MAP_TYPE_LRU_HASH, __u32, __u64, 4096);
DEFINE_MAP(unwind_config, BPF_MAP_TYPE_ARRAY, __u32, struct unwind_config, 1);

struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, 4096);
	__uint(map_flags, BPF_F_NO_PREALLOC);
	__type(key, __u32);
	__type(value, struct proc_unwind);
} unwind_procs SEC(".maps");

/* Asks user space to (re)load the tables of a process. */
static __always_inline void note_miss(__u32 tgid)
{
	if (bpf_map_lookup_elem(&unwind_miss, &tgid))
		return;
	__u64 now = bpf_ktime_get_ns();
	bpf_map_update_elem(&unwind_miss, &tgid, &now, BPF_NOEXIST);
}

/* All-ones when a > b, zero otherwise. Valid because user addresses stay
 * below 2^63. The searches below select with this mask instead of branching
 * so the verifier walks one path per iteration rather than 2^steps. */
static __always_inline __u64 gt_mask(__u64 a, __u64 b)
{
	__u64 m = (__u64)((__s64)(b - a) >> 63);
	barrier_var(m);
	return m;
}

static __always_inline struct unwind_mapping *find_mapping(struct proc_unwind *p, __u64 pc)
{
	__u32 n = p->n;
	if (n == 0 || n > MAX_UNWIND_MAPPINGS)
		return NULL;
	__u32 base = 0, len = n;
	for (int i = 0; i < MAPPING_SEARCH_STEPS; i++) {
		__u32 half = len >> 1;
		__u64 start = p->maps[(base + half) & (MAX_UNWIND_MAPPINGS - 1)].start;
		base += half & ~(__u32)gt_mask(start, pc);
		len -= half;
	}
	struct unwind_mapping *m = &p->maps[base & (MAX_UNWIND_MAPPINGS - 1)];
	if (pc < m->start || pc >= m->end)
		return NULL;
	return m;
}

static __always_inline struct unwind_row *find_row(struct unwind_mapping *m, __u64 vaddr)
{
	__u32 base = m->row_off, len = m->row_cnt;
	struct unwind_row *row;

	for (int i = 0; i < ROW_SEARCH_STEPS; i++) {
		__u32 half = len >> 1;
		__u32 idx = base + half;
		row = bpf_map_lookup_elem(&unwind_rows, &idx);
		if (!row)
			return NULL;
		base += half & ~(__u32)gt_mask(row->pc, vaddr);
		len -= half;
	}
	row = bpf_map_lookup_elem(&unwind_rows, &base);
	if (!row || row->pc > vaddr)
		return NULL;
	return row;
}

/* Frame record layout is [fp] = caller fp, [fp+8] = return address on both
 * x86-64 and arm64. Caller frames live at higher addresses, which also
 * stops loops through corrupted records. */
static __always_inline long fp_step(struct unwind_state *u)
{
	__u64 rec[2];

	if (u->fp == 0 || bpf_probe_read_user(rec, sizeof(rec), (void *)u->fp))
		return 1;
	if (rec[0] != 0 && rec[0] <= u->fp)
		return 1;
	u->sp = u->fp + 16;
	u->fp = rec[0];
	u->pc = STRIP_RA(rec[1]);
	u->lr = 0;
	return u->pc == 0;
}

static __always_inline long dwarf_step(struct unwind_state *u, struct unwind_row *row)
{
	__u8 fp_rule = row->rules & 0xf, ra_rule = row->rules >> 4;
	__u64 base, cfa, ra, fp = u->fp;

	if (row->cfa == CFA_SP) {
		base = u->sp;
	} else {
		if (u->fp == 0)
			return 1;
		base = u->fp;
	}
	cfa = base + (__s64)row->cfa_offset;
	if (cfa < u->sp)
		return 1;

	if (ra_rule == RULE_OFFSET) {
		if (bpf_probe_read_user(&ra, sizeof(ra), (void *)(cfa + (__s64)row->ra_offset)))
			return 1;
	} else if (ra_rule == RULE_SAME && u->lr) {
		ra = u->lr;
	} else {
		return 1;
	}
	if (fp_rule == RULE_OFFSET) {
		if (bpf_probe_read_user(&fp, sizeof(fp), (void *)(cfa + (__s64)row->fp_offset)))
			return 1;
	} else if (fp_rule == RULE_UNDEFINED) {
		fp = 0;
	}
	u->sp = cfa;
	u->fp = fp;
	u->pc = STRIP_RA(ra);
	u->lr = 0;
	return u->pc == 0;
}

static long unwind_step(__u32 i, void *arg)
{
	struct unwind_state *u = arg;
	__u32 zero = 0;
	struct stack *s = bpf_map_lookup_elem(&scratch_stack, &zero);
	if (!s || u->len >= u->limit)
		return 1;
	s->ips[u->len & (MAX_STACK_DEPTH - 1)] = u->pc;
	u->len++;

	struct proc_unwind *p = bpf_map_lookup_elem(&unwind_procs, &u->tgid);
	if (!p)
		return 1;
	/* A return address may point one past the end of a noreturn call's
	 * function, so callers are looked up at the call instruction. */
	__u64 pc = u->len == 1 ? u->pc : u->pc - 1;
	struct unwind_mapping *m = find_mapping(p, pc);
	if (!m) {
		u->missed = 1;
		return fp_step(u);
	}
	if (m->row_cnt == 0)
		return fp_step(u);
	struct unwind_row *row = find_row(m, pc - m->bias);
	if (!row || (row->cfa != CFA_SP && row->cfa != CFA_FP))
		return fp_step(u);
	return dwarf_step(u, row);
}

static __always_inline __u64 capture_user_stack(void *ctx)
{
	struct task_struct *task = (void *)bpf_get_current_task_btf();
	__u32 tgid = task->tgid;
	__u32 zero = 0;

	if (!task->mm)
		return 0;
	if (!bpf_map_lookup_elem(&unwind_procs, &tgid)) {
		note_miss(tgid);
		return capture_stack(ctx, BPF_F_USER_STACK);
	}
	struct pt_regs___user *regs = (void *)bpf_task_pt_regs((void *)task);
	if (!regs)
		return capture_stack(ctx, BPF_F_USER_STACK);

	struct unwind_config *cfg = bpf_map_lookup_elem(&unwind_config, &zero);
	__u32 limit = MAX_STACK_DEPTH;
	if (cfg) {
		if (cfg->depth > 0 && cfg->depth < limit)
			limit = cfg->depth;
		if (cfg->mode == UNWIND_MODE_FRAME_POINTER)
			return capture_stack(ctx, BPF_F_USER_STACK);
	}
	struct unwind_state u = { .tgid = tgid, .limit = limit };
#if defined(__TARGET_ARCH_x86)
	u.pc = BPF_CORE_READ(regs, ip);
	u.sp = BPF_CORE_READ(regs, sp);
	u.fp = BPF_CORE_READ(regs, bp);
#else
	u.pc = BPF_CORE_READ(regs, pc);
	u.sp = BPF_CORE_READ(regs, sp);
	u.fp = BPF_CORE_READ(regs, regs[29]);
	u.lr = STRIP_RA(BPF_CORE_READ(regs, regs[30]));
#endif
	if (u.pc == 0)
		return 0;
	bpf_loop(MAX_STACK_DEPTH, unwind_step, &u, 0);
	if (u.missed)
		note_miss(tgid);

	struct stack *s = bpf_map_lookup_elem(&scratch_stack, &zero);
	if (!s || u.len == 0)
		return 0;
	s->len = u.len;
	return intern_stack(s, BPF_F_USER_STACK);
}

/* The new image invalidates every table of the process. */
SEC("tp_btf/sched_process_exec")
int BPF_PROG(on_exec, struct task_struct *p)
{
	__u32 tgid = p->tgid;

	bpf_map_delete_elem(&unwind_procs, &tgid);
	return 0;
}
#else
static __always_inline __u64 capture_user_stack(void *ctx)
{
	return capture_stack(ctx, BPF_F_USER_STACK);
}
#endif

/* Returns integer argument n of a uprobed function at entry; n must be a
 * constant. Arguments past the registers are read from the user stack. */
static __always_inline __u64 uprobe_arg(void *ctx, int n)
{
	__u64 *regs = ctx;
	__u64 v = 0;

	if (n < UPROBE_REG_ARGS) {
		/* Keep the load at a constant context offset across cookie branches. */
		v = regs[UPROBE_ARG_REG(n)];
		barrier_var(v);
		return v;
	}
	bpf_probe_read_user(&v, sizeof(v), (void *)(regs[UPROBE_SP] + UPROBE_STACK_ARGS + 8 * (n - UPROBE_REG_ARGS)));
	return v;
}

/* Reads the per-thread trace context the instrumented application published.
 * The writer makes seq odd while updating; a torn or stale record is ignored. */
static __always_inline bool read_trace_ref(const struct tls_ref *ref, __u32 tgid, struct trace_ctx *out)
{
	if (!ref || ref->tgid != tgid)
		return false;

	struct user_tls tls;
	if (bpf_probe_read_user(&tls, sizeof(tls), (void *)ref->addr))
		return false;
	if (tls.magic != TLS_MAGIC || tls.version != TLS_VERSION || (tls.seq & 1))
		return false;

	__u64 seq2;
	if (bpf_probe_read_user(&seq2, sizeof(seq2), (void *)(ref->addr + __builtin_offsetof(struct user_tls, seq))))
		return false;
	if (seq2 != tls.seq)
		return false;

	__u64 *w = (__u64 *)tls.ctx.trace_id;
	if (w[0] == 0 && w[1] == 0)
		return false;
	*out = tls.ctx;
	return true;
}

SEC("uprobe")
int on_tls_register(void *ctx)
{
	__u64 id = bpf_get_current_pid_tgid();
	struct tls_ref ref = {
		.addr = uprobe_arg(ctx, 0),
		.tgid = id >> 32,
	};
#ifdef ETRACE_TASK_STORAGE
	struct task_struct *cur = (void *)bpf_get_current_task_btf();
	struct task_hot *h = bpf_task_storage_get(&task_hot, cur, 0, ref.addr ? BPF_LOCAL_STORAGE_GET_F_CREATE : 0);
	if (!h)
		return 0;
	h->has_tls = 0;
	if (ref.addr) {
		h->tls = ref;
		h->has_tls = 1;
	}
#else
	__u32 tid = (__u32)id;
	if (ref.addr == 0) {
		bpf_map_delete_elem(&tls_reg, &tid);
		return 0;
	}
	bpf_map_update_elem(&tls_reg, &tid, &ref, BPF_ANY);
#endif
	return 0;
}

#ifdef ETRACE_TASK_STORAGE
/* Ordered read of the sequence count; see struct task_hot. */
static __always_inline __u32 start_seq_load(struct task_hot *h)
{
	return __sync_fetch_and_add(&h->start_seq, 0);
}

static __always_inline void start_seq_bump(struct task_hot *h)
{
	/* Using the result keeps the fetching, fully ordered form. */
	__u32 seq = __sync_fetch_and_add(&h->start_seq, 1);
	barrier_var(seq);
}

static __always_inline void set_start(struct task_hot *h, const struct start_rec *rec)
{
	start_seq_bump(h);
	h->start = *rec;
	h->has_start = 1;
	start_seq_bump(h);
}

static __always_inline void clear_start(struct task_hot *h)
{
	start_seq_bump(h);
	h->has_start = 0;
	start_seq_bump(h);
}
#endif

/* The fields of a wakee's open wait that sched_waking needs. */
struct wait_start {
	__u64 ts;
	__u32 tgid;
	__u8 reason;
	__u8 sampled;
};

#ifdef ETRACE_TASK_STORAGE
static __always_inline bool wakee_start(struct task_hot *h, struct wait_start *out)
{
	__u32 seq = start_seq_load(h);
	if ((seq & 1) || !h->has_start)
		return false;
	out->ts = h->start.ts;
	out->tgid = h->start.tgid;
	out->reason = h->start.reason;
	out->sampled = h->start.sampled;
	return start_seq_load(h) == seq;
}
#endif

static __always_inline __u64 chain_hash(struct chain *c)
{
	__u64 h = 0xcbf29ce484222325ULL;

	for (int i = 0; i < MAX_HOPS; i++) {
		if (i >= c->n)
			break;
		struct hop *hp = &c->hops[i];
		__u64 *comm = (__u64 *)hp->comm;
		h = mix(h, comm[0]);
		h = mix(h, comm[1]);
		h = mix(h, hp->wake_kstack);
		h = mix(h, hp->wake_ustack);
		h = mix(h, hp->wait_kstack);
		h = mix(h, hp->wait_ustack);
		h = mix(h, hp->has_wait);
	}
	return h ? h : 1;
}

/* Fills c with the waker hop. If the waker had itself just finished a wait
 * overlapping the wakee's wait, the chain that ended that wait is appended
 * so blocking propagates transitively. */
static __always_inline void fill_chain(void *ctx, struct chain *c, __u64 wakee_start)
{
	__builtin_memset(c, 0, sizeof(*c));

	struct task_struct *cur = (void *)bpf_get_current_task_btf();
	struct hop *h0 = &c->hops[0];
	__u32 pc = preempt_count();

	c->n = 1;
	h0->wake_kstack = capture_stack(ctx, 0);

	/* In interrupt context the current task is merely interrupted, so the
	 * waker is the interrupt itself and the chain stops here. */
	if (pc & (NMI_MASK | HARDIRQ_MASK)) {
		__builtin_memcpy(h0->comm, "[hardirq]", 10);
		return;
	}
	if (pc & SOFTIRQ_OFFSET) {
		__builtin_memcpy(h0->comm, "[softirq]", 10);
		return;
	}

	__u32 waker = cur->pid;
	h0->pid = waker;
	h0->tgid = cur->tgid;
	if (waker == 0) {
		__builtin_memcpy(h0->comm, "[idle]", 7);
		return;
	}
	bpf_get_current_comm(h0->comm, sizeof(h0->comm));
	if (capture_user_stacks)
		h0->wake_ustack = capture_user_stack(ctx);
#ifdef ETRACE_TASK_STORAGE
	struct task_hot *wh = bpf_task_storage_get(&task_hot, cur, 0, 0);
	if (!wh)
		return;
	h0->has_trace = wh->has_tls && read_trace_ref(&wh->tls, cur->tgid, &h0->trace);
	struct last_wait *lw = wh->has_last ? &wh->last : NULL;
#else
	h0->has_trace = read_trace_ref(bpf_map_lookup_elem(&tls_reg, &waker), cur->tgid, &h0->trace);
	struct last_wait *lw = bpf_map_lookup_elem(&last_waits, &waker);
#endif
	if (lw && lw->end > wakee_start) {
		__u64 from = lw->start > wakee_start ? lw->start : wakee_start;
		h0->has_wait = 1;
		h0->wait_kstack = lw->kstack;
		h0->wait_ustack = lw->ustack;
		h0->wait_ns = lw->end - from;

		for (int i = 0; i < MAX_HOPS - 1; i++) {
			if (i >= lw->chain.n || i + 1 >= chain_depth)
				break;
			c->hops[i + 1] = lw->chain.hops[i];
			c->n = i + 2;
		}
	}
}

/* Runs in the waker's context; hop 0 of the chain is the waker. */
SEC("tp_btf/sched_waking")
int BPF_PROG(on_waking, struct task_struct *p)
{
	if (chain_depth == 0 || !wanted(p))
		return 0;

#ifdef ETRACE_TASK_STORAGE
	struct task_hot *h = bpf_task_storage_get(&task_hot, p, 0, 0);
	struct wait_start start;
	if (!h || !wakee_start(h, &start) || start.reason != REASON_BLOCKED || start.tgid != p->tgid ||
	    !start.sampled)
		return 0;
	h->has_wake = 0;
	fill_chain(ctx, &h->wake, start.ts);
	h->has_wake = 1;
#else
	__u32 wakee = p->pid;
	struct start_rec *start = bpf_map_lookup_elem(&starts, &wakee);
	if (!start || start->reason != REASON_BLOCKED || start->tgid != p->tgid || !start->sampled)
		return 0;
	__u64 wakee_start = start->ts;

	__u32 zero = 0;
	struct chain *c = bpf_map_lookup_elem(&scratch_chain, &zero);
	if (!c)
		return 0;
	fill_chain(ctx, c, wakee_start);
	if (bpf_map_update_elem(&wakes, &wakee, c, BPF_ANY))
		record_drop(DROP_WAKE);
#endif
	return 0;
}

static __always_inline void accumulate_into(void *map, struct offcpu_key *key, __u64 delta, struct chain *c)
{
	struct offcpu_val *v = bpf_map_lookup_elem(map, key);
	if (!v) {
		struct offcpu_val init = {};
		bpf_map_update_elem(map, key, &init, BPF_NOEXIST);
		v = bpf_map_lookup_elem(map, key);
		if (!v) {
			record_drop(DROP_COUNTS);
			return;
		}
	}
	/* counts_0/counts_1 are PERCPU_HASH, so each CPU updates its own slot. */
	v->total_ns += delta;
	v->count += 1;
	if (!c)
		return;
	for (int i = 0; i < MAX_HOPS; i++) {
		if (i >= c->n)
			break;
		v->hop_wait_ns[i] += c->hops[i].wait_ns;
	}
}

static __always_inline void accumulate(struct offcpu_key *key, __u64 delta, struct chain *c)
{
	__u32 zero = 0;
	__u32 *gen = bpf_map_lookup_elem(&generation, &zero);
	if (gen && (*gen & 1))
		accumulate_into(&counts_1, key, delta, c);
	else
		accumulate_into(&counts_0, key, delta, c);
}

/* stream and launches describe a GPU wait and are 0 for off-CPU waits. */
static __always_inline void emit_event(__u64 start_ns, struct trace_ctx *trace, struct offcpu_key *key, __u64 now,
				       struct chain *c, __u64 stream, __u32 launches, struct task_struct *task)
{
	count_traffic(EVENT_ATTEMPTED);
	struct event *e = bpf_ringbuf_reserve(&events, sizeof(*e), 0);
	if (!e) {
		count_traffic(EVENT_LOST);
		record_drop(DROP_EVENT);
		return;
	}
	__builtin_memset(e, 0, sizeof(*e));
	__u64 birth = BPF_CORE_READ(task, start_boottime);
	e->birth_lo = (__u32)birth;
	e->birth_hi = birth >> 32;
	e->start_ns = start_ns;
	e->end_ns = now;
	e->pid = key->pid;
	e->tgid = key->tgid;
	__builtin_memcpy(e->comm, key->comm, sizeof(e->comm));
	e->kstack = key->kstack;
	e->ustack = key->ustack;
	e->py_stack = key->py_stack;
	e->reason = key->reason;
	e->gpu_api = key->gpu_api;
	e->gpu_op = key->gpu_op;
	e->gpu_kernel_kind = key->gpu_kernel_kind;
	e->gpu_kernel = key->gpu_kernel;
	e->gpu_stream = stream;
	e->gpu_launches = launches;
	if (trace)
		e->trace = *trace;
	else
		__builtin_memset(&e->trace, 0, sizeof(e->trace));
	if (c)
		bpf_probe_read_kernel(&e->chain, sizeof(e->chain), c);
	else
		e->chain.n = 0;
	bpf_ringbuf_submit(e, 0);
	count_traffic(EVENT_SUBMITTED);
}

/* Sets key->chain_id to the interned chain, or leaves it 0 when the chains
 * map is full. */
static __always_inline void intern_chain(struct offcpu_key *key, struct chain *c)
{
	if (!c || c->n == 0)
		return;
	key->chain_id = chain_hash(c);
	if (bpf_map_lookup_elem(&chains, &key->chain_id))
		return;
	if (bpf_map_update_elem(&chains, &key->chain_id, c, BPF_NOEXIST) && !bpf_map_lookup_elem(&chains, &key->chain_id)) {
		record_drop(DROP_CHAIN);
		key->chain_id = 0;
	}
}

static __always_inline bool gpu_open(const struct gpu_wait *w, __u32 tgid, __u64 now)
{
	return w && w->tgid == tgid && now >= w->ts && now - w->ts < GPU_WAIT_TIMEOUT_NS;
}

static __always_inline void on_block(void *ctx, struct task_struct *prev, __u64 now)
{
	__u8 reason = task_state(prev) == TASK_RUNNING ? REASON_PREEMPTED : REASON_BLOCKED;
	if (reason == REASON_PREEMPTED && !include_preempted)
		return;

	__u32 pid = prev->pid;
	count_traffic(WAIT_ENTERED);
	struct start_rec rec = {
		.ts = now,
		.tgid = prev->tgid,
		.reason = reason,
	};
#ifdef ETRACE_TASK_STORAGE
	struct task_hot *h = bpf_task_storage_get(&task_hot, prev, 0, BPF_LOCAL_STORAGE_GET_F_CREATE);
	if (!h) {
		record_drop(DROP_START);
		return;
	}
	if (gpu_enabled) {
		struct task_gpu *g = bpf_task_storage_get(&task_gpu, prev, 0, 0);
		rec.in_gpu = g && g->open && gpu_open(&g->wait, rec.tgid, now);
	}
	if (tls_enabled)
		rec.has_trace = h->has_tls && read_trace_ref(&h->tls, rec.tgid, &rec.trace);
#else
	if (gpu_enabled)
		rec.in_gpu = gpu_open(bpf_map_lookup_elem(&gpu_waits, &pid), rec.tgid, now);
	if (tls_enabled)
		rec.has_trace = read_trace_ref(bpf_map_lookup_elem(&tls_reg, &pid), rec.tgid, &rec.trace);
#endif
	struct offcpu_sample_decision dec = decide_wait(pid, now, rec.has_trace);
	rec.sampled = dec.stack;
	rec.required = dec.required;
	if (!rec.sampled)
		record_sample_drop();
	if (rec.sampled) {
		rec.kstack = capture_stack(ctx, 0);
		if (rec.kstack)
			count_traffic(STACK_CAPTURED);
		if (capture_user_stacks) {
			rec.ustack = capture_user_stack(ctx);
			rec.py_stack = capture_py_stack(pid);
		}
	}
#ifdef ETRACE_TASK_STORAGE
	set_start(h, &rec);
#else
	if (bpf_map_update_elem(&starts, &pid, &rec, BPF_ANY))
		record_drop(DROP_START);
#endif
}

/* Ends the wait in start. A blocked wait becomes the thread's last wait for
 * later wakeup chains; a wait inside a CUDA call only lends its wakeup chain
 * to the GPU wait; any other wait in range is counted. */
static __always_inline void finish_wait(struct task_struct *next, __u64 now, struct start_rec *start,
					struct chain *c, struct last_wait *lw, struct gpu_wait *gpu)
{
	__u64 delta = now - start->ts;
	if (lw) {
		lw->start = start->ts;
		lw->end = now;
		lw->kstack = start->kstack;
		lw->ustack = start->ustack;
		if (c)
			bpf_probe_read_kernel(&lw->chain, sizeof(lw->chain), c);
		else
			lw->chain.n = 0;
	}

	if (start->in_gpu) {
		if (gpu && c) {
			bpf_probe_read_kernel(&gpu->chain, sizeof(gpu->chain), c);
			gpu->has_chain = 1;
		}
		return;
	}

	if (delta < min_block_ns || delta > max_block_ns) {
		count_traffic(DURATION_FILTERED);
		return;
	}

	struct offcpu_key key;
	__builtin_memset(&key, 0, sizeof(key));
	key.pid = next->pid;
	key.tgid = start->tgid;
	key.ustack = start->ustack;
	key.kstack = start->kstack;
	key.py_stack = start->py_stack;
	key.reason = start->reason;
	bpf_probe_read_kernel_str(key.comm, sizeof(key.comm), next->comm);

	intern_chain(&key, c);
	accumulate(&key, delta, key.chain_id ? c : NULL);

	if ((start->sampled || start->required) &&
	    ((emit_traced_events && start->has_trace) || (slow_event_ns && delta >= slow_event_ns)))
		emit_event(start->ts, start->has_trace ? &start->trace : NULL, &key, now, c, 0, 0, next);
}

#ifdef ETRACE_TASK_STORAGE
static __always_inline void on_resume(struct task_struct *next, __u64 now)
{
	struct task_hot *h = bpf_task_storage_get(&task_hot, next, 0, 0);
	if (!h || !h->has_start)
		return;
	struct start_rec *start = &h->start;
	if (start->tgid == next->tgid) {
		bool blocked = start->reason == REASON_BLOCKED;
		struct chain *c = blocked && h->has_wake ? &h->wake : NULL;
		struct gpu_wait *gpu = NULL;
		if (start->in_gpu) {
			struct task_gpu *g = bpf_task_storage_get(&task_gpu, next, 0, 0);
			if (g && g->open)
				gpu = &g->wait;
		}
		finish_wait(next, now, start, c, blocked ? &h->last : NULL, gpu);
		if (blocked)
			h->has_last = 1;
	}
	h->has_wake = 0;
	clear_start(h);
}
#else
static __always_inline void on_resume(struct task_struct *next, __u64 now)
{
	__u32 pid = next->pid;
	struct start_rec *start = bpf_map_lookup_elem(&starts, &pid);
	if (!start)
		return;
	if (start->tgid != next->tgid) {
		bpf_map_delete_elem(&starts, &pid);
		return;
	}

	struct chain *c = NULL;
	struct last_wait *lw = NULL;
	__u32 zero = 0;
	if (start->reason == REASON_BLOCKED) {
		c = bpf_map_lookup_elem(&wakes, &pid);
		lw = bpf_map_lookup_elem(&scratch_wait, &zero);
	}
	finish_wait(next, now, start, c, lw,
		    start->in_gpu ? bpf_map_lookup_elem(&gpu_waits, &pid) : NULL);
	if (lw)
		bpf_map_update_elem(&last_waits, &pid, lw, BPF_ANY);
	if (c)
		bpf_map_delete_elem(&wakes, &pid);
	bpf_map_delete_elem(&starts, &pid);
}
#endif

SEC("tp_btf/sched_switch")
int BPF_PROG(on_switch, bool preempt, struct task_struct *prev, struct task_struct *next)
{
	if (cheap_target_filter) {
		__u8 p = offcpu_cheap_target_possible((__u32)prev->pid, (__u32)prev->tgid, target_tgid);
		__u8 n = offcpu_cheap_target_possible((__u32)next->pid, (__u32)next->tgid, target_tgid);
		if (!p && !n)
			return 0;
		__u64 now = bpf_ktime_get_ns();
		if (p && wanted(prev))
			on_block(ctx, prev, now);
		if (n && wanted(next))
			on_resume(next, now);
		return 0;
	}

	__u64 now = bpf_ktime_get_ns();

	if (wanted(prev))
		on_block(ctx, prev, now);
	if (wanted(next))
		on_resume(next, now);
	return 0;
}

#include "gpu_context.bpf.h"

static __always_inline struct gpu_key stream_key(const struct gpu_thread *state, __u64 stream, __u64 cookie)
{
	struct gpu_key key = { .context = state->active.cookie, .handle = stream <= 2 ? 0 : stream };
	if (stream > 2) {
		struct stream_lifetime *lifetime = bpf_map_lookup_elem(&stream_lifetimes, &key);
		if (lifetime)
			key.owner = lifetime->cookie;
	} else if (stream == 2 || (!stream && (cookie & GPU_PTDS))) {
		key.owner = state->owner;
	}
	return key;
}

static __always_inline void clear_stream(struct gpu_key *key)
{
	struct gpu_key slot = { .context = key->context, .handle = key->handle };
	struct stream_lifetime *life = bpf_map_lookup_elem(&stream_lifetimes, &slot);
	if (life && key->owner && life->cookie != key->owner) {
		record_drop(DROP_GPU_IDENTITY);
		return;
	}
	if (life) {
		key->owner = life->cookie;
		bpf_map_delete_elem(&stream_lifetimes, &slot);
	}
	bpf_map_delete_elem(&stream_launches, key);
	struct nccl_mark *mark = bpf_map_lookup_elem(&nccl_marks, key);
	if (mark) {
		struct nccl_mark *latest = bpf_map_lookup_elem(&context_marks, &key->context);
		__u64 ts = mark->ts;
		if (latest && ts)
			__sync_val_compare_and_swap(&latest->ts, ts, 0);
		bpf_map_delete_elem(&nccl_marks, key);
	}
}

SEC("uprobe")
int on_stream_create(void *ctx)
{
	struct task_struct *cur = (void *)bpf_get_current_task_btf();
	if (!wanted(cur))
		return 0;
	__u32 tid = cur->pid;
	__u64 cookie = bpf_get_attach_cookie(ctx);
	struct create_slot slot = { .tid = tid, .event = cookie & GPU_CREATE_EVENT };
	struct gpu_create *prev = bpf_map_lookup_elem(&gpu_creates, &slot);
	if (prev) {
		prev->depth++;
		return 0;
	}
	struct gpu_thread *state = current_gpu(cur);
	if (!state)
		return 0;
	struct gpu_create create = {
		.out = uprobe_arg(ctx, 0),
		.flags = (cookie & GPU_CREATE_HAS_FLAGS) ? (__u32)uprobe_arg(ctx, 1) : 0,
		.depth = 1,
		.context = state->active.cookie,
		.sequence = state->sequence,
	};
	if (bpf_map_update_elem(&gpu_creates, &slot, &create, BPF_ANY))
		invalidate_gpu(state);
	return 0;
}

SEC("uretprobe")
int on_stream_created(void *ctx)
{
	__u32 tid = bpf_get_current_pid_tgid();
	struct create_slot slot = { .tid = tid, .event = bpf_get_attach_cookie(ctx) & GPU_CREATE_EVENT };
	struct gpu_create *create = bpf_map_lookup_elem(&gpu_creates, &slot);
	if (!create)
		return 0;
	if (create->depth > 1) {
		create->depth--;
		return 0;
	}
	struct gpu_thread *state = current_gpu((void *)bpf_get_current_task_btf());
	struct gpu_key key = { .context = create->context };
	if (!state || state->active.cookie != create->context || state->sequence != create->sequence) {
		record_drop(DROP_GPU_IDENTITY);
	} else if (!(__u32)((__u64 *)ctx)[UPROBE_RC]) {
		if (bpf_probe_read_user(&key.handle, sizeof(key.handle), (void *)create->out) || key.handle <= 2) {
			record_drop(DROP_GPU_IDENTITY);
		} else if (slot.event) {
			/* Only a locally created event is known to be empty before its first record.
			 * IPC handles may be recorded outside the observed process. */
			struct event_binding empty = {};
			if (create->flags & CUDA_EVENT_INTERPROCESS)
				bpf_map_delete_elem(&event_streams, &key);
			else if (bpf_map_update_elem(&event_streams, &key, &empty, BPF_ANY))
				invalidate_gpu(state);
		} else {
			struct stream_lifetime life = { .cookie = next_cookie(), .blocking = !(create->flags & 1) };
			clear_stream(&key);
			key.owner = 0;
			if (!life.cookie || bpf_map_update_elem(&stream_lifetimes, &key, &life, BPF_NOEXIST))
				invalidate_gpu(state);
		}
	}
	bpf_map_delete_elem(&gpu_creates, &slot);
	return 0;
}

static __always_inline bool live_marker(const struct nccl_mark *mark, __u64 drain, __u64 cutoff)
{
	return mark && mark->ts > drain && mark->ts <= cutoff;
}

static __always_inline void snapshot_gpu(struct gpu_wait *w, struct task_struct *cur, __u64 arg, __u64 cookie)
{
	__u8 kind = (__u8)(cookie >> 8);
	if (kind == GPU_ARG_STREAM)
		w->stream = arg;
	if (kind == GPU_ARG_NONE && w->api != 3 && w->api != 12)
		return;
	struct gpu_thread *state = current_gpu(cur);
	if (!state)
		return;
	w->context = state->active.cookie;
	w->sequence = state->sequence;
	struct launch *l;
	struct nccl_mark *mark;
	if (kind == GPU_ARG_NONE) {
		mark = bpf_map_lookup_elem(&context_marks, &w->context);
		l = bpf_map_lookup_elem(&context_launches, &w->context);
	} else if (kind == GPU_ARG_EVENT) {
		struct gpu_key event = { .context = w->context, .handle = arg };
		struct event_binding *binding = bpf_map_lookup_elem(&event_streams, &event);
		if (!binding || binding->ts > w->ts) {
			w->context = 0;
			record_drop(DROP_GPU_IDENTITY);
			return;
		}
		if (!binding->ts) {
			w->context = 0;
			return;
		}
		w->stream = binding->stream;
		w->owner = binding->owner;
		w->event = arg;
		w->record = binding->ts;
		mark = &binding->mark;
		l = &binding->launch;
	} else {
		struct gpu_key key = stream_key(state, arg, cookie);
		w->owner = key.owner;
		mark = bpf_map_lookup_elem(&nccl_marks, &key);
		l = bpf_map_lookup_elem(&stream_launches, &key);
	}
	if (live_marker(mark, state->drain, w->ts)) {
		w->mark_ts = mark->ts;
		w->nccl_op = mark->op;
	}
	if (!l || !l->ts || l->ts > w->ts)
		return;
	w->kernel = l->kernel;
	w->kernel_kind = l->kind;
	w->launches = l->ts > state->drain ? l->count : 0;
	w->launch_ts = l->ts;
}

static __always_inline void consume_launch(struct launch *launch, const struct gpu_wait *w)
{
	if (launch && launch->ts == w->launch_ts)
		__sync_val_compare_and_swap(&launch->count, w->launches, 0);
}

static __always_inline void finish_gpu(struct gpu_wait *w, bool success)
{
	if (!w->context)
		return;
	struct gpu_thread *state = current_gpu((void *)bpf_get_current_task_btf());
	if (!success || !state || state->active.cookie != w->context || state->sequence != w->sequence) {
		w->kernel = 0;
		w->kernel_kind = 0;
		w->launches = 0;
		w->nccl_op = 0;
		if (success)
			record_drop(DROP_GPU_IDENTITY);
		return;
	}
	struct nccl_mark *latest = bpf_map_lookup_elem(&context_marks, &w->context);
	if (latest && w->mark_ts)
		__sync_val_compare_and_swap(&latest->ts, w->mark_ts, 0);
	if (w->api == 3 || w->api == 12) {
		struct context_lifetime *life = bpf_map_lookup_elem(&gpu_contexts, &state->active.key);
		if (life && life->cookie == w->context) {
			__u64 old = life->drain;
			if (old < w->ts && __sync_val_compare_and_swap(&life->drain, old, w->ts) != old)
				record_drop(DROP_GPU_IDENTITY);
		}
		consume_launch(bpf_map_lookup_elem(&context_launches, &w->context), w);
		return;
	}
	struct gpu_key key = { .context = w->context, .owner = w->owner, .handle = w->stream <= 2 ? 0 : w->stream };
	struct nccl_mark *mark = bpf_map_lookup_elem(&nccl_marks, &key);
	if (mark && w->mark_ts)
		__sync_val_compare_and_swap(&mark->ts, w->mark_ts, 0);
	consume_launch(bpf_map_lookup_elem(&stream_launches, &key), w);
	if (!key.handle && !key.owner)
		consume_launch(bpf_map_lookup_elem(&context_launches, &w->context), w);
	if (w->event) {
		struct gpu_key event = { .context = w->context, .handle = w->event };
		struct event_binding *binding = bpf_map_lookup_elem(&event_streams, &event);
		if (binding && binding->ts == w->record) {
			__sync_val_compare_and_swap(&binding->mark.ts, w->mark_ts, 0);
			consume_launch(&binding->launch, w);
		}
	}
}

/* GPU waits. The agent attaches on_gpu_enter and on_gpu_exit as a uprobe
 * and uretprobe pair to every host-blocking CUDA call, with the API index as
 * the attach cookie (Linux 5.15). The wait is timed from call to return, so
 * it is seen whether the driver spins on the CPU or sleeps. cudart calls
 * libcuda, so both layers may fire; a call made deeper on the stack of an
 * open wait only bumps the depth and the outermost call is recorded. */
SEC("uprobe")
int on_gpu_enter(void *ctx)
{
	struct task_struct *cur = (void *)bpf_get_current_task_btf();
	if (!wanted(cur))
		return 0;

	__u32 tid = cur->pid;
	__u64 now = bpf_ktime_get_ns();
	__u64 sp = ((__u64 *)ctx)[UPROBE_SP];
#ifdef ETRACE_TASK_STORAGE
	struct task_gpu *g = bpf_task_storage_get(&task_gpu, cur, 0, BPF_LOCAL_STORAGE_GET_F_CREATE);
	if (!g) {
		record_drop(DROP_GPU);
		return 0;
	}
	struct gpu_wait *open = g->open ? &g->wait : NULL;
#else
	struct gpu_wait *open = bpf_map_lookup_elem(&gpu_waits, &tid);
#endif
	if (open && open->tgid == (__u32)cur->tgid && open->depth > 0 && now >= open->ts &&
	    now - open->ts < GPU_WAIT_TIMEOUT_NS && sp < open->sp) {
		if (open->depth < 255)
			open->depth++;
		else {
			open->context = 0;
			open->kernel_kind = 0;
			open->nccl_op = 0;
			record_drop(DROP_GPU_IDENTITY);
		}
		return 0;
	}

	if (open && open->depth)
		record_drop(DROP_GPU_IDENTITY);

#ifdef ETRACE_TASK_STORAGE
	/* Whatever is left is a call whose return was never seen. */
	g->open = 0;
	struct gpu_wait *w = &g->wait;
	struct task_hot *h = bpf_task_storage_get(&task_hot, cur, 0, 0);
	struct tls_ref *tls = h && h->has_tls ? &h->tls : NULL;
#else
	__u32 zero = 0;
	struct gpu_wait *w = bpf_map_lookup_elem(&scratch_gpu, &zero);
	if (!w)
		return 0;
	struct tls_ref *tls = bpf_map_lookup_elem(&tls_reg, &tid);
#endif
	__u64 cookie = bpf_get_attach_cookie(ctx);
	__builtin_memset(w, 0, sizeof(*w));
	count_traffic(WAIT_ENTERED);
	w->ts = now;
	w->sp = sp;
	w->tgid = cur->tgid;
	w->api = (__u8)cookie;
	snapshot_gpu(w, cur, uprobe_arg(ctx, 0), cookie);
	w->depth = 1;
	w->has_trace = read_trace_ref(tls, w->tgid, &w->trace);
	w->sampled = sample_wait(tid, now, w->has_trace);
	if (!w->sampled)
		record_sample_drop();
	w->ustack = capture_user_stacks && w->sampled ? capture_user_stack(ctx) : 0;
	w->py_stack = capture_user_stacks && w->sampled ? capture_py_stack(tid) : 0;
	if (w->ustack)
		count_traffic(STACK_CAPTURED);
#ifdef ETRACE_TASK_STORAGE
	g->open = 1;
#else
	if (bpf_map_update_elem(&gpu_waits, &tid, w, BPF_ANY))
		gpu_map_failure();
#endif
	return 0;
}

SEC("uretprobe")
int on_gpu_exit(void *ctx)
{
	__u64 id = bpf_get_current_pid_tgid();
	__u32 tid = (__u32)id, tgid = id >> 32;
#ifdef ETRACE_TASK_STORAGE
	struct task_gpu *g = bpf_task_storage_get(&task_gpu, (void *)bpf_get_current_task_btf(), 0, 0);
	if (!g || !g->open)
		return 0;
	struct gpu_wait *w = &g->wait;
#else
	struct gpu_wait *w = bpf_map_lookup_elem(&gpu_waits, &tid);
#endif
	if (!w || w->tgid != tgid || w->depth == 0)
		return 0;
	if (w->depth > 1) {
		w->depth--;
		return 0;
	}
	w->depth = 0;

	__u64 now = bpf_ktime_get_ns();
	__u64 delta = now - w->ts;
	bool matched = w->api == (__u8)bpf_get_attach_cookie(ctx) && delta < GPU_WAIT_TIMEOUT_NS;
	if (!matched)
		record_drop(DROP_GPU_IDENTITY);
	finish_gpu(w, matched && !(__u32)((__u64 *)ctx)[UPROBE_RC]);
	if (delta < gpu_min_wait_ns || delta > max_block_ns)
		goto out;

	struct offcpu_key key;
	__builtin_memset(&key, 0, sizeof(key));
	key.gpu_kernel = w->kernel;
	key.gpu_kernel_kind = w->kernel_kind;

	key.pid = tid;
	key.tgid = tgid;
	key.ustack = w->ustack;
	key.py_stack = w->py_stack;
	key.reason = REASON_GPU;
	key.gpu_api = w->api;
	key.gpu_op = w->nccl_op;
	bpf_get_current_comm(key.comm, sizeof(key.comm));

	struct chain *c = w->has_chain ? &w->chain : NULL;
	intern_chain(&key, c);
	accumulate(&key, delta, key.chain_id ? c : NULL);
	if (w->sampled &&
	    ((emit_traced_events && w->has_trace) || (slow_event_ns && delta >= slow_event_ns)))
		emit_event(w->ts, w->has_trace ? &w->trace : NULL, &key, now, c, w->stream, w->launches,
		           (void *)bpf_get_current_task_btf());
out:
#ifdef ETRACE_TASK_STORAGE
	g->open = 0;
#else
	bpf_map_delete_elem(&gpu_waits, &tid);
#endif
	return 0;
}

static __always_inline void submit_marker(void *ctx, struct marker_call *call)
{
	__u32 tid = bpf_get_current_pid_tgid();
	/* Runtime and driver wrappers share a slot. CUDA events issued by NCCL
	 * are independent operations with their own return probes. */
	struct marker_slot slot = { .tid = tid, .nccl = call->action == SUBMIT_NCCL };
	struct marker_call *previous = bpf_map_lookup_elem(&marker_calls, &slot);
	call->sp = ((__u64 *)ctx)[UPROBE_SP];
	if (previous && call->sp < previous->sp) {
		previous->depth++;
		return;
	}
	if (previous)
		record_drop(DROP_GPU_IDENTITY);
	call->depth = 1;
	if (bpf_map_update_elem(&marker_calls, &slot, call, BPF_ANY))
		invalidate_gpu(bpf_map_lookup_elem(&gpu_threads, &tid));
}

SEC("uprobe")
int on_stream_destroy(void *ctx)
{
	struct task_struct *cur = (void *)bpf_get_current_task_btf();
	if (!wanted(cur))
		return 0;
	struct gpu_thread *state = current_gpu(cur);
	if (!state)
		return 0;
	struct marker_call call = {
		.action = bpf_get_attach_cookie(ctx) ? DESTROY_EVENT : DESTROY_STREAM,
		.key = { .context = state->active.cookie, .handle = uprobe_arg(ctx, 0) },
		.sequence = state->sequence,
	};
	if (call.action == DESTROY_STREAM)
		call.key = stream_key(state, call.key.handle, 0);
	submit_marker(ctx, &call);
	return 0;
}

SEC("uprobe")
int on_nccl_enter(void *ctx)
{
	struct task_struct *cur = (void *)bpf_get_current_task_btf();
	if (!wanted(cur))
		return 0;
	struct gpu_thread *state = current_gpu(cur);
	if (!state)
		return 0;
	__u64 cookie = bpf_get_attach_cookie(ctx);
	__u64 stream, comm;
	switch (cookie >> 8) {
	case 5:
		comm = uprobe_arg(ctx, 4);
		stream = uprobe_arg(ctx, 5);
		break;
	case 6:
		comm = uprobe_arg(ctx, 5);
		stream = uprobe_arg(ctx, 6);
		break;
	case 7:
		comm = uprobe_arg(ctx, 6);
		stream = uprobe_arg(ctx, 7);
		break;
	default:
		return 0;
	}
	struct marker_call call = {
		.action = SUBMIT_NCCL,
		.key = stream_key(state, stream, 0),
		.sequence = state->sequence,
		.binding.mark = { .op = (__u8)cookie, .comm = comm },
	};
	submit_marker(ctx, &call);
	return 0;
}

static __always_inline void store_nccl(void *map, void *key, const struct nccl_mark *source, struct gpu_thread *state)
{
	struct nccl_mark mark = *source;
	struct nccl_mark *old = bpf_map_lookup_elem(map, key);
	if (old && old->ts > state->drain && (old->comm != mark.comm || old->op != mark.op))
		mark.op = 0;
	if (bpf_map_update_elem(map, key, &mark, BPF_ANY))
		invalidate_gpu(state);
}

SEC("uprobe")
int on_gpu_event_record(void *ctx)
{
	struct task_struct *cur = (void *)bpf_get_current_task_btf();
	if (!wanted(cur))
		return 0;
	struct gpu_thread *state = current_gpu(cur);
	if (!state)
		return 0;
	__u64 stream = uprobe_arg(ctx, 1);
	struct gpu_key key = stream_key(state, stream, bpf_get_attach_cookie(ctx));
	struct marker_call call = {
		.action = RECORD_EVENT,
		.key = { .context = key.context, .handle = uprobe_arg(ctx, 0) },
		.sequence = state->sequence,
		.binding = { .stream = stream, .owner = key.owner, .ts = bpf_ktime_get_ns() },
	};
	struct nccl_mark *mark = bpf_map_lookup_elem(&nccl_marks, &key);
	if (live_marker(mark, state->drain, call.binding.ts))
		call.binding.mark = *mark;
	struct launch *launch = bpf_map_lookup_elem(&stream_launches, &key);
	if (launch && launch->ts <= call.binding.ts && launch->ts > state->drain)
		call.binding.launch = *launch;
	submit_marker(ctx, &call);
	return 0;
}

SEC("uprobe")
int on_gpu_stream_wait_event(void *ctx)
{
	struct task_struct *cur = (void *)bpf_get_current_task_btf();
	if (!wanted(cur))
		return 0;
	struct gpu_thread *state = current_gpu(cur);
	if (!state)
		return 0;
	struct gpu_key event = { .context = state->active.cookie, .handle = uprobe_arg(ctx, 1) };
	struct event_binding *binding = bpf_map_lookup_elem(&event_streams, &event);
	if (!binding) {
		record_drop(DROP_GPU_IDENTITY);
		return 0;
	}
	if (!binding->ts)
		return 0;
	struct marker_call call = {
		.action = STREAM_GATE,
		.key = stream_key(state, uprobe_arg(ctx, 0), bpf_get_attach_cookie(ctx)),
		.sequence = state->sequence,
		.binding = *binding,
	};
	submit_marker(ctx, &call);
	return 0;
}

SEC("uretprobe")
int on_gpu_marker_exit(void *ctx)
{
	__u32 tid = bpf_get_current_pid_tgid();
	struct marker_slot slot = { .tid = tid, .nccl = bpf_get_attach_cookie(ctx) != 0 };
	struct marker_call *call = bpf_map_lookup_elem(&marker_calls, &slot);
	if (!call)
		return 0;
	if (call->depth > 1) {
		call->depth--;
		return 0;
	}
	if ((__u32)((__u64 *)ctx)[UPROBE_RC])
		goto out;
	struct gpu_thread *state = current_gpu((void *)bpf_get_current_task_btf());
	if (!state || call->key.context != state->active.cookie || call->sequence != state->sequence) {
		record_drop(DROP_GPU_IDENTITY);
		goto out;
	}
	struct gpu_key key = call->key;
	struct event_binding *binding = &call->binding;
	switch (call->action) {
	case DESTROY_STREAM:
		if (key.handle > 2)
			clear_stream(&key);
		break;
	case DESTROY_EVENT:
		bpf_map_delete_elem(&event_streams, &key);
		break;
	case RECORD_EVENT:
		binding->ts = bpf_ktime_get_ns();
		if (bpf_map_update_elem(&event_streams, &key, binding, BPF_ANY))
			invalidate_gpu(state);
		break;
	case SUBMIT_NCCL:
		binding->mark.ts = bpf_ktime_get_ns();
		store_nccl(&nccl_marks, &key, &binding->mark, state);
		store_nccl(&context_marks, &key.context, &binding->mark, state);
		break;
	case STREAM_GATE: {
		if (key.handle == (binding->stream <= 2 ? 0 : binding->stream) && key.owner == binding->owner)
			break;
		if (binding->mark.ts > state->drain) {
			binding->mark.ts = bpf_ktime_get_ns();
			store_nccl(&nccl_marks, &key, &binding->mark, state);
		}
		struct launch *previous = bpf_map_lookup_elem(&stream_launches, &key);
		if (binding->launch.ts > state->drain && (!previous || previous->ts < binding->launch.ts) &&
		    bpf_map_update_elem(&stream_launches, &key, &binding->launch, BPF_ANY))
			invalidate_gpu(state);
		break;
	}
	}
out:
	bpf_map_delete_elem(&marker_calls, &slot);
	return 0;
}

/* Launch tracking. These probes fire for every kernel launch, so the agent
 * counts hits in launch_hits and detaches them when the rate gets too high
 * for the uprobe trap cost. */
static __always_inline void note_launch(void *map, void *key, __u64 kernel, __u8 kind,
                                        struct gpu_thread *state, __u64 now)
{
	struct launch *l = bpf_map_lookup_elem(map, key);
	if (!l || l->ts <= state->drain) {
		struct launch init = { .kernel = kernel, .ts = now, .count = 1, .kind = kind };
		if (bpf_map_update_elem(map, key, &init, l ? BPF_EXIST : BPF_NOEXIST))
			invalidate_gpu(state);
		return;
	}
	l->kernel = kernel;
	l->kind = kind;
	l->ts = now;
	__sync_fetch_and_add(&l->count, 1);
}

SEC("uprobe")
int on_gpu_launch(void *ctx)
{
	struct task_struct *cur = (void *)bpf_get_current_task_btf();
	if (!wanted(cur))
		return 0;

	__u32 zero = 0;
	__u64 *hits = bpf_map_lookup_elem(&launch_hits, &zero);
	if (hits)
		(*hits)++;

	struct gpu_thread *state = current_gpu(cur);
	if (!state)
		return 0;
	__u32 tid = cur->pid;
	__u64 cookie = bpf_get_attach_cookie(ctx);
	__u64 kernel = 0, stream = 0, cfg;
	__u8 kind = 0, open_scope = 0, consume_scope = 0;
	switch ((__u8)cookie) {
	case LAUNCH_CU:
		kernel = uprobe_arg(ctx, 0);
		stream = uprobe_arg(ctx, 8);
		kind = KERNEL_FUNC;
		consume_scope = 1;
		break;
	case LAUNCH_CU_EX:
		cfg = uprobe_arg(ctx, 0);
		bpf_probe_read_user(&stream, sizeof(stream), (void *)(cfg + LAUNCH_CONFIG_STREAM));
		kernel = uprobe_arg(ctx, 1);
		kind = KERNEL_FUNC;
		consume_scope = 1;
		break;
	case LAUNCH_CUDA:
		kernel = uprobe_arg(ctx, 0);
		stream = uprobe_arg(ctx, 7);
		kind = KERNEL_STUB;
		open_scope = 1;
		break;
	case LAUNCH_CUDA_HANDLE: {
		struct gpu_key hk = { .context = state->active.cookie, .handle = uprobe_arg(ctx, 0) };
		__u64 *stub = bpf_map_lookup_elem(&runtime_stubs, &hk);
		stream = uprobe_arg(ctx, 7);
		open_scope = 1;
		if (stub) {
			kernel = *stub;
			kind = KERNEL_STUB;
		} else {
			/* The runtime caches the handle once per host stub. When
			 * attaching late, only the launch caller is observable. */
#if defined(__TARGET_ARCH_x86)
			bpf_probe_read_user(&kernel, sizeof(kernel), (void *)((__u64 *)ctx)[UPROBE_SP]);
#else
			kernel = ((__u64 *)ctx)[30]; /* x30, the link register */
			barrier_var(kernel);
#endif
			kind = KERNEL_CALLER;
		}
		break;
	}
	case LAUNCH_CUDA_EX:
		cfg = uprobe_arg(ctx, 0);
		bpf_probe_read_user(&stream, sizeof(stream), (void *)(cfg + LAUNCH_CONFIG_STREAM));
		kernel = uprobe_arg(ctx, 1);
		kind = KERNEL_STUB;
		open_scope = 1;
		break;
	case LAUNCH_CU_GRAPH:
		kernel = uprobe_arg(ctx, 0);
		stream = uprobe_arg(ctx, 1);
		kind = KERNEL_GRAPH;
		consume_scope = 1;
		break;
	case LAUNCH_CUDA_GRAPH:
		kernel = uprobe_arg(ctx, 0);
		stream = uprobe_arg(ctx, 1);
		kind = KERNEL_GRAPH;
		open_scope = 1;
		break;
	default:
		return 0;
	}

	__u64 now = bpf_ktime_get_ns();
	if (open_scope) {
		struct launch_scope *scope = bpf_map_lookup_elem(&launch_scope, &tid);
		if (scope) {
			struct launch_scope open = *scope;
			if (now - open.ts > LAUNCH_SCOPE_TIMEOUT_NS)
				open.depth = 0;
			open.depth++;
			open.ts = now;
			bpf_map_update_elem(&launch_scope, &tid, &open, BPF_ANY);
			/* __cudaLaunchKernel can tail-call cudaLaunchKernel. */
			if (open.depth > 1)
				return 0;
		} else {
			struct launch_scope init = { .depth = 1, .ts = now };
			bpf_map_update_elem(&launch_scope, &tid, &init, BPF_NOEXIST);
		}
	} else if (consume_scope) {
		struct launch_scope *scope = bpf_map_lookup_elem(&launch_scope, &tid);
		if (scope) {
			if (now - scope->ts <= LAUNCH_SCOPE_TIMEOUT_NS && scope->depth > 0)
				return 0;
			bpf_map_delete_elem(&launch_scope, &tid);
		}
	}
	if (kind == KERNEL_FUNC) {
		struct gpu_key function = { .context = state->active.cookie, .handle = kernel };
		__u64 *token = bpf_map_lookup_elem(&driver_functions, &function);
		kernel = token ? *token : 0;
	}
	struct gpu_key hk = stream_key(state, stream, cookie);
	note_launch(&stream_launches, &hk, kernel, kind, state, now);
	/* Streams created before attachment have unknown flags. Only a
	 * confirmed blocking stream participates in the legacy barrier. */
	struct gpu_key slot = { .context = hk.context, .handle = hk.handle };
	struct stream_lifetime *life = stream > 2 ? bpf_map_lookup_elem(&stream_lifetimes, &slot) : NULL;
	if (life && life->cookie == hk.owner && life->blocking) {
		struct gpu_key legacy = { .context = hk.context };
		note_launch(&stream_launches, &legacy, kernel, kind, state, now);
	}
	note_launch(&context_launches, &hk.context, kernel, kind, state, now);
	return 0;
}

/* Closes the runtime launch scope opened on entry. */
SEC("uretprobe")
int on_gpu_launch_ret(void *ctx)
{
	(void)ctx;
	struct task_struct *cur = (void *)bpf_get_current_task_btf();
	if (!wanted(cur))
		return 0;

	__u32 tid = cur->pid;
	struct launch_scope *scope = bpf_map_lookup_elem(&launch_scope, &tid);
	if (!scope)
		return 0;
	if (bpf_ktime_get_ns() - scope->ts > LAUNCH_SCOPE_TIMEOUT_NS) {
		bpf_map_delete_elem(&launch_scope, &tid);
		return 0;
	}
	struct launch_scope open = *scope;
	if (open.depth > 0)
		open.depth--;
	if (open.depth == 0)
		bpf_map_delete_elem(&launch_scope, &tid);
	else
		bpf_map_update_elem(&launch_scope, &tid, &open, BPF_ANY);
	return 0;
}

/* cuModuleGetFunction(CUfunction *out, CUmodule, const char *name) and
 * cuLibraryGetKernel(CUkernel *out, CUlibrary, const char *name): the
 * handle written to *out is named on return. */
SEC("uprobe")
int on_gpu_fn_enter(void *ctx)
{
	struct task_struct *cur = (void *)bpf_get_current_task_btf();
	if (!wanted(cur))
		return 0;

	__u32 tid = cur->pid;
	/* Materialize both fixed register offsets before testing the cookie.
	 * A variable offset into pt_regs is rejected by the verifier. */
	__u64 stub = uprobe_arg(ctx, 1);
	__u64 name = uprobe_arg(ctx, 2);
	barrier_var(stub);
	barrier_var(name);
	struct fn_lookup fl = { .out = uprobe_arg(ctx, 0) };
	if (bpf_get_attach_cookie(ctx))
		fl.stub = stub;
	else
		fl.name = name;
	bpf_map_update_elem(&fn_lookups, &tid, &fl, BPF_ANY);
	return 0;
}

SEC("uretprobe")
int on_gpu_fn_exit(void *ctx)
{
	__u64 id = bpf_get_current_pid_tgid();
	__u32 tid = (__u32)id;
	struct fn_lookup *fl = bpf_map_lookup_elem(&fn_lookups, &tid);
	if (!fl)
		return 0;

	struct gpu_thread *state = current_gpu((void *)bpf_get_current_task_btf());
	struct gpu_key hk = { .context = state ? state->active.cookie : 0 };
	struct kernel_name n = {};
	if (state && !(__u32)((__u64 *)ctx)[UPROBE_RC] &&
	    !bpf_probe_read_user(&hk.handle, sizeof(hk.handle), (void *)fl->out) && hk.handle) {
		if (fl->stub) {
			__u64 stub = fl->stub;
			if (bpf_map_update_elem(&runtime_stubs, &hk, &stub, BPF_ANY))
				record_drop(DROP_GPU);
		} else if (bpf_probe_read_user_str(n.name, sizeof(n.name), (void *)fl->name) > 0) {
			struct handle_key name = { .tgid = id >> 32, .handle = next_cookie() };
			if (!name.handle || bpf_map_update_elem(&kernel_names, &name, &n, BPF_ANY) ||
			    bpf_map_update_elem(&driver_functions, &hk, &name.handle, BPF_ANY))
				gpu_map_failure();
		}
	}
	bpf_map_delete_elem(&fn_lookups, &tid);
	return 0;
}

SEC("tp_btf/sched_process_exit")
int BPF_PROG(on_exit, struct task_struct *p)
{
	__u32 tid = p->pid;
#ifndef ETRACE_TASK_STORAGE
	bpf_map_delete_elem(&starts, &tid);
	bpf_map_delete_elem(&wakes, &tid);
	bpf_map_delete_elem(&last_waits, &tid);
	bpf_map_delete_elem(&tls_reg, &tid);
	bpf_map_delete_elem(&gpu_waits, &tid);
#endif
	bpf_map_delete_elem(&launch_scope, &tid);
	bpf_map_delete_elem(&fn_lookups, &tid);
	struct create_slot create = { .tid = tid };
	bpf_map_delete_elem(&gpu_creates, &create);
	create.event = GPU_CREATE_EVENT;
	bpf_map_delete_elem(&gpu_creates, &create);
	bpf_map_delete_elem(&py_tstates, &tid);
	struct marker_slot slot = { .tid = tid };
	bpf_map_delete_elem(&marker_calls, &slot);
	slot.nccl = 1;
	bpf_map_delete_elem(&marker_calls, &slot);
	bpf_map_delete_elem(&context_calls, &tid);
	if (!bpf_map_delete_elem(&gpu_threads, &tid) && tid == p->tgid)
		record_drop(DROP_GPU_IDENTITY);
	if (tid == p->tgid) {
		bpf_map_delete_elem(&py_procs, &tid);
	}
	return 0;
}

#ifdef ETRACE_TASK_STORAGE
struct seq_file;

struct bpf_iter_meta {
	struct seq_file *seq;
} __attribute__((preserve_access_index));

struct bpf_iter__task {
	struct bpf_iter_meta *meta;
	struct task_struct *task;
} __attribute__((preserve_access_index));

/* Record kinds of dump_waits; each header is followed by the value. */
#define DUMP_START 1
#define DUMP_GPU 2

struct dump_header {
	__u32 tid;
	__u32 kind;
};
_Static_assert(sizeof(struct dump_header) == 8, "dump_header ABI");

/* Lists the open waits of every wanted thread. User space cannot walk task
 * storage, so the agent reads this iterator where it used to walk starts and
 * gpu_waits. A record is written whole or not at all: the iterator replays an
 * object whose output did not fit the read buffer. */
SEC("iter/task")
int dump_waits(struct bpf_iter__task *ctx)
{
	struct seq_file *seq = ctx->meta->seq;
	struct task_struct *task = ctx->task;
	if (!task || !wanted(task))
		return 0;
	struct dump_header hdr = { .tid = task->pid };
	struct task_hot *h = bpf_task_storage_get(&task_hot, task, 0, 0);
	if (h) {
		__u32 seq_before = start_seq_load(h);
		struct start_rec rec = h->start;
		bool open = h->has_start;
		if (open && !(seq_before & 1) && start_seq_load(h) == seq_before) {
			hdr.kind = DUMP_START;
			bpf_seq_write(seq, &hdr, sizeof(hdr));
			bpf_seq_write(seq, &rec, sizeof(rec));
		}
	}
	struct task_gpu *g = bpf_task_storage_get(&task_gpu, task, 0, 0);
	if (g && g->open && g->wait.depth) {
		hdr.kind = DUMP_GPU;
		bpf_seq_write(seq, &hdr, sizeof(hdr));
		bpf_seq_write(seq, &g->wait, sizeof(g->wait));
	}
	return 0;
}
#endif

char LICENSE[] SEC("license") = "Dual BSD/GPL";
