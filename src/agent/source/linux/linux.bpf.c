// SPDX-License-Identifier: GPL-2.0 OR BSD-2-Clause
#include <linux/bpf.h>
#include <bpf/bpf_helpers.h>
#include <bpf/bpf_core_read.h>
#include <bpf/bpf_tracing.h>

#include "abi.h"

#if defined(__TARGET_ARCH_x86)
#define ARG0 14
#define ARG1 13
#define RET 10
#define FUTEX_NR 202
#elif defined(__TARGET_ARCH_arm64)
#define ARG0 0
#define ARG1 1
#define RET 0
#define FUTEX_NR 98
#else
#error unsupported architecture
#endif

#pragma clang attribute push(__attribute__((preserve_access_index)), apply_to = record)
struct kernfs_node { __u64 id; };
struct cgroup { struct kernfs_node *kn; };
struct css_set { struct cgroup *dfl_cgrp; };
struct cgroup_subsys_state { struct cgroup *cgroup; };
struct task_group { struct cgroup_subsys_state css; };
struct rq { int cpu; };
struct cfs_rq {
	struct rq *rq;
	struct task_group *tg;
};
struct task_struct {
	int pid;
	int tgid;
	int exit_state;
	__u64 start_boottime;
	unsigned int __state;
	struct css_set *cgroups;
};
struct task_struct___old { long state; };
struct request_queue { int id; };
struct request {
	struct request_queue *q;
	unsigned int __data_len;
};
#pragma clang attribute pop

struct {
	__uint(type, BPF_MAP_TYPE_RINGBUF);
	__uint(max_entries, 1 << 22);
} records SEC(".maps");

struct {
	__uint(type, BPF_MAP_TYPE_ARRAY);
	__uint(max_entries, 1);
	__type(key, __u32);
	__type(value, struct linux_config);
} control SEC(".maps");

struct {
	__uint(type, BPF_MAP_TYPE_ARRAY);
	__uint(max_entries, 1);
	__type(key, __u32);
	__type(value, __u64);
} losses SEC(".maps");

struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, 16384);
	__type(key, __u64);
	__type(value, __u64);
} futex_calls SEC(".maps");

struct request_state {
	__u64 revision;
	__u64 token;
	__u32 remaining;
};

struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, 16384);
	__type(key, __u64);
	__type(value, struct request_state);
} io_calls SEC(".maps");

static __always_inline __u64 *loss_count(void)
{
	__u32 key = 0;
	return bpf_map_lookup_elem(&losses, &key);
}

static __always_inline void drop(void)
{
	__u64 *loss = loss_count();
	if (loss)
		__sync_fetch_and_add(loss, 1);
}

static __always_inline void submit(struct linux_record *r)
{
	__u64 *loss = loss_count();
	if (loss)
		r->drops = *loss;
	if (bpf_ringbuf_output(&records, r, sizeof(*r), 0))
		drop();
}

static __always_inline int initialize(struct linux_record *r, struct task_struct *t, __u32 kind)
{
	__u32 key = 0;
	struct linux_config *cfg = bpf_map_lookup_elem(&control, &key);
	if (!cfg || !cfg->revision)
		return 0;
	r->revision = cfg->revision;
	r->ts = bpf_ktime_get_ns();
	r->cpu = bpf_get_smp_processor_id();
	r->kind = kind;
	if (!t)
		return 1;
	r->tgid = BPF_CORE_READ(t, tgid);
	if (!r->tgid || (cfg->target && cfg->target != r->tgid) || r->tgid == cfg->exclude)
		return 0;
	r->tid = BPF_CORE_READ(t, pid);
	r->start = BPF_CORE_READ(t, start_boottime);
	if (bpf_core_field_exists(t->cgroups->dfl_cgrp->kn->id))
		r->cgroup = BPF_CORE_READ(t, cgroups, dfl_cgrp, kn, id);
	return r->tid != 0;
}

static __always_inline int task_event(struct task_struct *t, __u32 kind)
{
	struct linux_record r = {};
	if (initialize(&r, t, kind)) {
		if (kind == LS_WAKING)
			r.object = bpf_get_current_pid_tgid();
		submit(&r);
	}
	return 0;
}

static __always_inline int switched(struct bpf_raw_tracepoint_args *ctx, int has_prev_state)
{
	struct task_struct *prev = (void *)ctx->args[1];
	struct linux_record r = {};
	if (initialize(&r, prev, LS_SLEEP) && !BPF_CORE_READ(prev, exit_state)) {
		unsigned long state;
		if (has_prev_state)
			state = (__u32)ctx->args[3];
		else if (bpf_core_field_exists(prev->__state))
			state = BPF_CORE_READ(prev, __state);
		else
			state = BPF_CORE_READ((struct task_struct___old *)prev, state);
		if (ctx->args[0] || !state)
			r.kind = LS_PREEMPT;
		submit(&r);
	}
	return task_event((void *)ctx->args[2], LS_IN);
}

SEC("raw_tp/sched_switch")
int ls_switch(struct bpf_raw_tracepoint_args *ctx) { return switched(ctx, 0); }
SEC("raw_tp/sched_switch")
int ls_switch_ext(struct bpf_raw_tracepoint_args *ctx) { return switched(ctx, 1); }

SEC("raw_tp/sched_waking")
int ls_waking(struct bpf_raw_tracepoint_args *ctx) { return task_event((void *)ctx->args[0], LS_WAKING); }
SEC("raw_tp/sched_wakeup")
int ls_wake(struct bpf_raw_tracepoint_args *ctx) { return task_event((void *)ctx->args[0], LS_WAKE); }
SEC("raw_tp/sched_wakeup_new")
int ls_new(struct bpf_raw_tracepoint_args *ctx) { return task_event((void *)ctx->args[0], LS_NEW); }
SEC("raw_tp/sched_process_fork")
int ls_fork(struct bpf_raw_tracepoint_args *ctx) { return task_event((void *)ctx->args[1], LS_FORK); }
SEC("raw_tp/sched_process_exit")
int ls_exit(struct bpf_raw_tracepoint_args *ctx)
{
	__u64 id = bpf_get_current_pid_tgid();
	bpf_map_delete_elem(&futex_calls, &id);
	return task_event((void *)ctx->args[0], LS_EXIT);
}
SEC("raw_tp/sched_process_exec")
int ls_exec(struct bpf_raw_tracepoint_args *ctx) { return task_event((void *)ctx->args[0], LS_EXEC); }

SEC("raw_tp/sys_enter")
int ls_futex(struct bpf_raw_tracepoint_args *ctx)
{
	if (ctx->args[1] != FUTEX_NR)
		return 0;
	struct linux_record r = {};
	if (!initialize(&r, (void *)bpf_get_current_task(), LS_FUTEX))
		return 0;
	__u64 *regs = (void *)ctx->args[0];
	if (bpf_probe_read_kernel(&r.value, sizeof(r.value), &regs[ARG1])) {
		drop();
		return 0;
	}
	__u64 id = bpf_get_current_pid_tgid();
	if (bpf_map_update_elem(&futex_calls, &id, &r.revision, BPF_ANY))
		drop();
	else
		submit(&r);
	return 0;
}

SEC("raw_tp/sys_exit")
int ls_futex_end(struct bpf_raw_tracepoint_args *ctx)
{
	__u64 id = bpf_get_current_pid_tgid();
	__u64 *rev = bpf_map_lookup_elem(&futex_calls, &id);
	if (!rev)
		return 0;
	struct linux_record r = {};
	if (initialize(&r, (void *)bpf_get_current_task(), LS_FUTEX_END) && *rev == r.revision) {
		r.value = ctx->args[1];
		submit(&r);
	}
	bpf_map_delete_elem(&futex_calls, &id);
	return 0;
}

SEC("uprobe")
int ls_mutex(__u64 *regs)
{
	struct linux_record r = {};
	__u32 kind = bpf_get_attach_cookie(regs);
	if (!initialize(&r, (void *)bpf_get_current_task(), kind))
		return 0;
	if (kind == LS_INIT || kind == LS_LOCK || kind == LS_UNLOCK || kind == LS_DESTROY) {
		r.object = regs[ARG0];
		if (kind == LS_INIT)
			r.value = regs[ARG1] != 0;
	} else {
		r.value = (int)regs[RET];
	}
	submit(&r);
	return 0;
}

SEC("raw_tp/mm_vmscan_direct_reclaim_begin")
int ls_reclaim(void *ctx) { return task_event((void *)bpf_get_current_task(), LS_RECLAIM); }
SEC("raw_tp/mm_vmscan_direct_reclaim_end")
int ls_reclaim_end(void *ctx) { return task_event((void *)bpf_get_current_task(), LS_RECLAIM_END); }

static __always_inline int block_event(struct request *req, __u32 kind, __u32 bytes)
{
	struct linux_record r = {};
	if (!initialize(&r, kind == LS_ISSUE ? (void *)bpf_get_current_task() : 0, kind))
		return 0;
	__u64 key = (__u64)req;
	if (kind == LS_ISSUE) {
		struct request_state state = {
			.revision = r.revision, .token = r.ts, .remaining = BPF_CORE_READ(req, __data_len),
		};
		if (bpf_map_update_elem(&io_calls, &key, &state, BPF_ANY)) {
			drop();
			return 0;
		}
		r.object = state.token;
		r.value = state.remaining;
	} else {
		struct request_state *state = bpf_map_lookup_elem(&io_calls, &key);
		if (!state)
			return 0;
		if (state->revision != r.revision) {
			bpf_map_delete_elem(&io_calls, &key);
			return 0;
		}
		r.object = state->token;
		r.value = bytes;
		if (kind == LS_REQUEUE || bytes >= state->remaining)
			bpf_map_delete_elem(&io_calls, &key);
		else
			state->remaining -= bytes;
	}
	r.cpu = BPF_CORE_READ(req, q, id);
	submit(&r);
	return 0;
}

SEC("raw_tp/block_rq_issue")
int ls_issue(struct bpf_raw_tracepoint_args *ctx) { return block_event((void *)ctx->args[0], LS_ISSUE, 0); }
SEC("raw_tp/block_rq_complete")
int ls_complete(struct bpf_raw_tracepoint_args *ctx) { return block_event((void *)ctx->args[0], ctx->args[1] ? LS_REQUEUE : LS_COMPLETE, ctx->args[2]); }
SEC("raw_tp/block_rq_requeue")
int ls_requeue(struct bpf_raw_tracepoint_args *ctx) { return block_event((void *)ctx->args[0], LS_REQUEUE, 0); }

static __always_inline int throttle_event(struct cfs_rq *cfs, __u32 kind)
{
	struct linux_record r = {};
	if (!initialize(&r, 0, kind))
		return 0;
	r.cgroup = BPF_CORE_READ(cfs, tg, css.cgroup, kn, id);
	r.cpu = BPF_CORE_READ(cfs, rq, cpu);
	if (r.cgroup)
		submit(&r);
	return 0;
}

SEC("kprobe/throttle_cfs_rq")
int ls_throttle(__u64 *regs) { return throttle_event((void *)regs[ARG0], LS_THROTTLE); }
SEC("kprobe/unthrottle_cfs_rq")
int ls_unthrottle(__u64 *regs) { return throttle_event((void *)regs[ARG0], LS_UNTHROTTLE); }

char LICENSE[] SEC("license") = "Dual BSD/GPL";
