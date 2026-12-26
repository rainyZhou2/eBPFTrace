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
struct cgroup;
struct cgroup_subsys_state {
	struct cgroup *cgroup;
	__u64 serial_nr;
	struct cgroup_subsys_state *parent;
};
struct cgroup {
	struct kernfs_node *kn;
	struct cgroup_subsys_state self;
};
struct css_set { struct cgroup *dfl_cgrp; };
struct task_group {
	struct cgroup_subsys_state css;
	struct task_group *parent;
};
struct rq { int cpu; };
struct cfs_rq {
	struct rq *rq;
	struct task_group *tg;
	unsigned int throttled : 1;
};
struct thread_info { unsigned int cpu; };
struct task_struct {
	int pid;
	int tgid;
	int exit_state;
	__u64 start_boottime;
	unsigned int __state;
	struct css_set *cgroups;
	struct thread_info thread_info;
	int prio;
	unsigned int policy;
	struct task_group *sched_task_group;
	_Bool throttled;
};
struct task_struct___old { long state; };
struct request_queue { int id; };
struct bio {
	struct bio *bi_next;
	unsigned char bi_status;
};
struct sock_common {
	struct { long long counter; } skc_cookie;
};
struct sock {
	struct sock_common __sk_common;
	__u16 sk_protocol;
};
struct tcp_sock { __u32 srtt_us; };
struct vm_area_struct;
struct pt_regs;
struct sk_buff;
struct request {
	struct bio *bio;
	struct request_queue *q;
	unsigned int __data_len;
};
#pragma clang attribute pop

/* Four 1 MiB ring buffer shards keep the 4 MiB memory budget while cutting
 * global rb->spinlock contention across cores by 4x. Userspace registers all
 * shards in one ring_buffer poller and sorts each poll batch by timestamp. */
#define DEFINE_RING(_name)               \
	struct {                         \
		__uint(type, BPF_MAP_TYPE_RINGBUF); \
		__uint(max_entries, 1 << 20);       \
	} _name SEC(".maps")

DEFINE_RING(records);
DEFINE_RING(records_1);
DEFINE_RING(records_2);
DEFINE_RING(records_3);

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
	/* Older verifiers require every byte passed to map_update_elem to be initialized. */
	__u32 reserved;
};

struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, 16384);
	__type(key, __u64);
	__type(value, struct request_state);
} io_calls SEC(".maps");

struct {
	__uint(type, BPF_MAP_TYPE_PERCPU_ARRAY);
	__uint(max_entries, 1);
	__type(key, __u32);
	__type(value, __u64);
} switches SEC(".maps");

struct call_slot {
	__u64 revision;
	__u64 address;
};

struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, 4096);
	__type(key, __u64);
	__type(value, struct call_slot);
} cfs_calls SEC(".maps");

struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, 16384);
	__type(key, __u64);
	__type(value, struct call_slot);
} bio_calls SEC(".maps");

struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, 16384);
	__type(key, __u64);
	__type(value, __u64);
} tcp_cookies SEC(".maps");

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
	long rc;
	switch (r->cpu & 3) {
	case 0:
		rc = bpf_ringbuf_output(&records, r, sizeof(*r), 0);
		break;
	case 1:
		rc = bpf_ringbuf_output(&records_1, r, sizeof(*r), 0);
		break;
	case 2:
		rc = bpf_ringbuf_output(&records_2, r, sizeof(*r), 0);
		break;
	default:
		rc = bpf_ringbuf_output(&records_3, r, sizeof(*r), 0);
		break;
	}
	if (rc)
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
	r->flags = cfg->flags;
	if (!t)
		return 1;
	r->tgid = BPF_CORE_READ(t, tgid);
	if (!r->tgid || (cfg->target && cfg->target != r->tgid) || r->tgid == cfg->exclude)
		return 0;
	r->tid = BPF_CORE_READ(t, pid);
	r->start = BPF_CORE_READ(t, start_boottime);
	if (bpf_core_field_exists(t->cgroups->dfl_cgrp->kn->id)) {
		struct cgroup *group = BPF_CORE_READ(t, cgroups, dfl_cgrp);
		r->cgroup = BPF_CORE_READ(group, kn, id);
		if (kind <= LS_EXIT && bpf_core_field_exists(group->self.serial_nr))
			r->cgroup_generation = BPF_CORE_READ(group, self.serial_nr);
	}
	return r->tid != 0;
}

static __always_inline void placement(struct linux_record *r, struct task_struct *t)
{
	if (bpf_core_field_exists(t->throttled))
		r->flags |= LS_TASK_THROTTLE_MODEL;
	if (bpf_core_field_exists(t->thread_info.cpu) &&
	    !BPF_CORE_READ_INTO(&r->queue_cpu, t, thread_info.cpu))
		r->flags |= LS_PLACED;
	if (!BPF_CORE_READ_INTO(&r->priority, t, prio))
		r->flags |= LS_PRIORITY;

	if (!(r->flags & LS_HIERARCHY))
		return;
	r->flags &= ~LS_HIERARCHY;
	if (!r->cgroup || !bpf_core_field_exists(t->sched_task_group) ||
	    !(r->flags & LS_PRIORITY) || r->priority < 100)
		return;
	unsigned int policy = 0;
	if (BPF_CORE_READ_INTO(&policy, t, policy) || (policy != 0 && policy != 3 && policy != 5))
		return;
	struct task_group *group = BPF_CORE_READ(t, sched_task_group);
	if (!group || BPF_CORE_READ(group, css.cgroup, kn, id) != r->cgroup)
		return;
	r->flags |= LS_HIERARCHY;
#pragma unroll
	for (int i = 0; i < LS_MAX_ANCESTORS; ++i) {
		group = BPF_CORE_READ(group, parent);
		if (!group)
			break;
		r->ancestors[i] = BPF_CORE_READ(group, css.cgroup, kn, id);
		r->ancestor_generations[i] = BPF_CORE_READ(group, css.cgroup, self.serial_nr);
	}
}

static __always_inline int task_event(struct task_struct *t, __u32 kind)
{
	struct linux_record r = {};
	if (initialize(&r, t, kind)) {
		if (kind == LS_WAKE || kind == LS_NEW)
			placement(&r, t);
		if (kind == LS_WAKING)
			r.object = bpf_get_current_pid_tgid();
		submit(&r);
	}
	return 0;
}

static __always_inline void peer(struct linux_record *r, struct task_struct *t, __u64 seq)
{
	if (!(r->flags & LS_DETAIL) || !t)
		return;
	r->sequence = seq;
	r->object = ((__u64)(__u32)BPF_CORE_READ(t, tgid) << 32) | (__u32)BPF_CORE_READ(t, pid);
	r->peer_priority = BPF_CORE_READ(t, prio);
	r->peer_start = BPF_CORE_READ(t, start_boottime);
}

static __always_inline int switched(struct bpf_raw_tracepoint_args *ctx, int has_prev_state)
{
	struct task_struct *prev = (void *)ctx->args[1];
	struct task_struct *next = (void *)ctx->args[2];
	__u32 key = 0;
	__u64 *counter = bpf_map_lookup_elem(&switches, &key);
	__u64 seq = counter ? ++*counter : 0;
	struct linux_record r = {};
	if (initialize(&r, prev, LS_SLEEP) && !BPF_CORE_READ(prev, exit_state)) {
		unsigned long state;
		if (has_prev_state)
			state = (__u32)ctx->args[3];
		else if (bpf_core_field_exists(prev->__state))
			state = BPF_CORE_READ(prev, __state);
		else
			state = BPF_CORE_READ((struct task_struct___old *)prev, state);
		if (ctx->args[0] || !state) {
			r.kind = LS_PREEMPT;
			if (ctx->args[0])
				r.flags |= LS_SWITCH_PREEMPT;
			if (bpf_core_field_exists(prev->throttled) && BPF_CORE_READ(prev, throttled))
				r.flags |= LS_TASK_THROTTLED;
			peer(&r, next, seq);
			placement(&r, prev);
		}
		submit(&r);
	}
	__builtin_memset(&r, 0, sizeof(r));
	if (initialize(&r, next, LS_IN)) {
		placement(&r, next);
		peer(&r, prev, seq);
		submit(&r);
	}
	return 0;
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
SEC("raw_tp/sched_migrate_task")
int ls_migrate(struct bpf_raw_tracepoint_args *ctx)
{
	struct linux_record r = {};
	if (initialize(&r, (void *)ctx->args[0], LS_MIGRATE)) {
		r.queue_cpu = ctx->args[1];
		submit(&r);
	}
	return 0;
}
SEC("raw_tp/cgroup_attach_task")
int ls_cgroup_move(struct bpf_raw_tracepoint_args *ctx)
{
	struct linux_record r = {};
	if (initialize(&r, (void *)ctx->args[2], LS_CGROUP_MOVE)) {
		r.value = ctx->args[3] != 0;
		submit(&r);
	}
	return 0;
}
SEC("raw_tp/sched_pi_setprio")
int ls_pi_priority(struct bpf_raw_tracepoint_args *ctx)
{
	struct task_struct *task = (void *)ctx->args[0];
	struct linux_record r = {};
	if (initialize(&r, task, LS_PI_PRIORITY)) {
		placement(&r, task);
		peer(&r, (void *)ctx->args[1], 0);
		submit(&r);
	}
	return 0;
}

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
	if (ctx->args[1] != FUTEX_NR && ctx->args[1] != 449)
		return 0;
	struct linux_record r = {};
	if (!initialize(&r, (void *)bpf_get_current_task(), LS_FUTEX))
		return 0;
	__u64 *regs = (void *)ctx->args[0];
	if (ctx->args[1] == 449)
		r.flags |= LS_FUTEX_WAITV;
	else if (bpf_probe_read_kernel(&r.value, sizeof(r.value), &regs[ARG1])) {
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

static __always_inline int pthread_call(__u64 *regs)
{
	struct linux_record r = {};
	__u32 kind = bpf_get_attach_cookie(regs);
	if (!initialize(&r, (void *)bpf_get_current_task(), kind))
		return 0;
	if (kind == LS_INIT || kind == LS_LOCK || kind == LS_UNLOCK || kind == LS_DESTROY ||
	    (kind >= LS_RW_INIT && kind <= LS_COND_BROADCAST && (kind - LS_RW_INIT) % 2 == 0)) {
		r.object = regs[ARG0];
		if (kind == LS_INIT || kind == LS_RW_INIT || kind == LS_SPIN_INIT)
			r.value = regs[ARG1] != 0;
		if (kind == LS_COND_WAIT || kind == LS_COND_TIMED)
			r.sequence = regs[ARG1];
	} else {
		r.value = (int)regs[RET];
	}
	submit(&r);
	return 0;
}

SEC("uprobe")
int ls_mutex(__u64 *regs) { return pthread_call(regs); }
SEC("uprobe")
int ls_pthread_rw(__u64 *regs) { return pthread_call(regs); }
SEC("uprobe")
int ls_pthread_spin(__u64 *regs) { return pthread_call(regs); }
SEC("uprobe")
int ls_pthread_cond(__u64 *regs) { return pthread_call(regs); }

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
			.revision = r.revision, .token = r.ts, .remaining = BPF_CORE_READ(req, __data_len), .reserved = 0,
		};
		if (bpf_map_update_elem(&io_calls, &key, &state, BPF_ANY)) {
			drop();
			return 0;
		}
		r.object = state.token;
		r.value = state.remaining;
		if (bpf_core_field_exists(req->bio)) {
			struct bio *bio = BPF_CORE_READ(req, bio);
			__u64 address = (__u64)bio;
			struct call_slot *pending = bpf_map_lookup_elem(&bio_calls, &address);
			if (pending && pending->revision == r.revision && !BPF_CORE_READ(bio, bi_next))
				r.sequence = pending->address;
		}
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

static __always_inline int throttle_event(struct cfs_rq *cfs, __u32 kind, __u64 revision)
{
	struct linux_record r = {};
	if (!initialize(&r, 0, kind) || (revision && revision != r.revision))
		return 0;
	if (!BPF_CORE_READ_BITFIELD_PROBED(cfs, throttled))
		return 0;
	r.flags |= LS_THROTTLED;
	r.cgroup = BPF_CORE_READ(cfs, tg, css.cgroup, kn, id);
	r.cgroup_generation = BPF_CORE_READ(cfs, tg, css.cgroup, self.serial_nr);
	if (r.cgroup && !BPF_CORE_READ_INTO(&r.cpu, cfs, rq, cpu))
		submit(&r);
	return 0;
}

SEC("kprobe/throttle_cfs_rq")
int ls_throttle(__u64 *regs)
{
	__u32 key = 0;
	struct linux_config *cfg = bpf_map_lookup_elem(&control, &key);
	if (!cfg || !cfg->revision)
		return 0;
	__u64 pid = bpf_get_current_pid_tgid();
	struct call_slot state = {.revision = cfg->revision, .address = regs[ARG0]};
	if (bpf_map_update_elem(&cfs_calls, &pid, &state, BPF_ANY))
		drop();
	return 0;
}
SEC("kretprobe/throttle_cfs_rq")
int ls_throttled(void *ctx)
{
	__u64 pid = bpf_get_current_pid_tgid();
	struct call_slot *state = bpf_map_lookup_elem(&cfs_calls, &pid);
	if (state) {
		throttle_event((void *)state->address, LS_THROTTLE, state->revision);
		bpf_map_delete_elem(&cfs_calls, &pid);
	}
	return 0;
}
SEC("kprobe/unthrottle_cfs_rq")
int ls_unthrottle(__u64 *regs) { return throttle_event((void *)regs[ARG0], LS_UNTHROTTLE, 0); }

static __always_inline int current_event(__u32 kind, __u64 object, __s64 value)
{
	struct linux_record r = {};
	if (initialize(&r, (void *)bpf_get_current_task(), kind)) {
		r.object = object;
		r.value = value;
		submit(&r);
	}
	return 0;
}

static __always_inline int bio_wait(__u64 key)
{
	struct linux_record r = {};
	if (!initialize(&r, (void *)bpf_get_current_task(), LS_BIO_WAIT))
		return 0;
	r.object = r.ts;
	struct call_slot slot = {.revision = r.revision, .address = r.object};
	if (bpf_map_update_elem(&bio_calls, &key, &slot, BPF_ANY))
		drop();
	else
		submit(&r);
	return 0;
}

static __always_inline __u64 cookie(struct sock *sk)
{
	return BPF_CORE_READ(sk, __sk_common.skc_cookie.counter);
}

static __always_inline int tcp_wait(struct sock *sk)
{
	struct linux_record r = {};
	if (!initialize(&r, (void *)bpf_get_current_task(), LS_TCP_WAIT) || BPF_CORE_READ(sk, sk_protocol) != 6)
		return 0;
	r.object = cookie(sk);
	r.value = BPF_CORE_READ((struct tcp_sock *)sk, srtt_us) >> 3;
	if (r.object && bpf_map_update_elem(&tcp_cookies, &r.object, &r.revision, BPF_ANY))
		drop();
	else
		submit(&r);
	return 0;
}

/* Trampoline variants of the kprobes in this file. fentry and fexit call the
 * program directly instead of trapping, and fexit sees the arguments, so the
 * quota pair needs no entry map. The loader prefers them and falls back to
 * the kprobes when the kernel rejects or cannot attach them (arm64 before
 * Linux 6.0 has no trampolines). */
SEC("fexit/throttle_cfs_rq")
int BPF_PROG(ls_throttle_exit, struct cfs_rq *cfs_rq)
{
	return throttle_event(cfs_rq, LS_THROTTLE, 0);
}
SEC("fentry/unthrottle_cfs_rq")
int BPF_PROG(ls_unthrottle_entry, struct cfs_rq *cfs_rq)
{
	return throttle_event(cfs_rq, LS_UNTHROTTLE, 0);
}
SEC("fentry/handle_mm_fault")
int BPF_PROG(ls_fault_entry)
{
	return current_event(LS_FAULT, 0, 0);
}
SEC("fexit/handle_mm_fault")
int BPF_PROG(ls_fault_exit, struct vm_area_struct *vma, unsigned long address, unsigned int flags,
	     struct pt_regs *regs, unsigned int ret)
{
	return current_event(LS_FAULT_END, 0, ret);
}
SEC("fentry/do_numa_page")
int BPF_PROG(ls_numa_entry)
{
	return current_event(LS_NUMA, 0, bpf_get_numa_node_id());
}
SEC("fexit/do_numa_page")
int BPF_PROG(ls_numa_exit)
{
	return current_event(LS_NUMA_END, 0, 0);
}
SEC("fentry/submit_bio_wait")
int BPF_PROG(ls_bio_wait_entry, struct bio *bio)
{
	return bio_wait((__u64)bio);
}
SEC("fexit/submit_bio_wait")
int BPF_PROG(ls_bio_wait_exit, struct bio *bio, int ret)
{
	return current_event(LS_BIO_WAIT_END, 0, ret);
}
SEC("fentry/sk_wait_data")
int BPF_PROG(ls_tcp_wait_entry, struct sock *sk)
{
	return tcp_wait(sk);
}
SEC("fexit/sk_wait_data")
int BPF_PROG(ls_tcp_wait_exit, struct sock *sk, long *timeo, const struct sk_buff *skb, int ret)
{
	return current_event(LS_TCP_WAIT_END, 0, ret);
}

SEC("kprobe/handle_mm_fault")
int ls_fault(void *ctx) { return current_event(LS_FAULT, 0, 0); }
SEC("kretprobe/handle_mm_fault")
int ls_fault_end(__u64 *regs) { return current_event(LS_FAULT_END, 0, (__u32)regs[RET]); }
SEC("kprobe/do_numa_page")
int ls_numa(void *ctx) { return current_event(LS_NUMA, 0, bpf_get_numa_node_id()); }
SEC("kretprobe/do_numa_page")
int ls_numa_end(void *ctx) { return current_event(LS_NUMA_END, 0, 0); }
SEC("raw_tp/mm_compaction_begin")
int ls_compact(void *ctx) { return current_event(LS_COMPACT, 0, 0); }
SEC("raw_tp/mm_compaction_end")
int ls_compact_end(void *ctx) { return current_event(LS_COMPACT_END, 0, 0); }
SEC("raw_tp/mm_vmscan_memcg_reclaim_begin")
int ls_memcg(void *ctx) { return current_event(LS_MEMCG, 0, 0); }
SEC("raw_tp/mm_vmscan_memcg_reclaim_end")
int ls_memcg_end(void *ctx) { return current_event(LS_MEMCG_END, 0, 0); }

SEC("kprobe/submit_bio_wait")
int ls_bio_wait(__u64 *regs)
{
	return bio_wait(regs[ARG0]);
}
SEC("kretprobe/submit_bio_wait")
int ls_bio_end(__u64 *regs) { return current_event(LS_BIO_WAIT_END, 0, (int)regs[RET]); }

static __always_inline int bio_event(struct bio *bio, __u32 kind)
{
	__u64 key = (__u64)bio;
	struct call_slot *slot = bpf_map_lookup_elem(&bio_calls, &key);
	if (!slot)
		return 0;
	struct linux_record r = {};
	if (initialize(&r, 0, kind) && slot->revision == r.revision) {
		r.object = slot->address;
		r.value = BPF_CORE_READ(bio, bi_status);
		submit(&r);
	}
	bpf_map_delete_elem(&bio_calls, &key);
	return 0;
}
SEC("raw_tp/block_bio_complete")
int ls_bio_done(struct bpf_raw_tracepoint_args *ctx) { return bio_event((void *)ctx->args[1], LS_BIO_DONE); }
SEC("raw_tp/block_bio_frontmerge")
int ls_frontmerge(struct bpf_raw_tracepoint_args *ctx) { return bio_event((void *)ctx->args[0], LS_BIO_MERGE); }
SEC("raw_tp/block_bio_backmerge")
int ls_backmerge(struct bpf_raw_tracepoint_args *ctx) { return bio_event((void *)ctx->args[0], LS_BIO_MERGE); }

SEC("raw_tp/irq_handler_entry")
int ls_irq(struct bpf_raw_tracepoint_args *ctx) { return current_event(LS_IRQ, ctx->args[0], 0); }
SEC("raw_tp/irq_handler_exit")
int ls_irq_end(struct bpf_raw_tracepoint_args *ctx) { return current_event(LS_IRQ_END, ctx->args[0], 0); }
SEC("raw_tp/softirq_entry")
int ls_softirq(struct bpf_raw_tracepoint_args *ctx) { return current_event(LS_SOFTIRQ, ctx->args[0], 0); }
SEC("raw_tp/softirq_exit")
int ls_softirq_end(struct bpf_raw_tracepoint_args *ctx) { return current_event(LS_SOFTIRQ_END, ctx->args[0], 0); }

SEC("kprobe/sk_wait_data")
int ls_tcp_wait(__u64 *regs)
{
	return tcp_wait((void *)regs[ARG0]);
}
SEC("kretprobe/sk_wait_data")
int ls_tcp_end(__u64 *regs) { return current_event(LS_TCP_WAIT_END, 0, (int)regs[RET]); }
SEC("raw_tp/tcp_retransmit_skb")
int ls_retransmit(struct bpf_raw_tracepoint_args *ctx)
{
	struct sock *sk = (void *)ctx->args[0];
	__u64 key = cookie(sk);
	__u64 *revision = bpf_map_lookup_elem(&tcp_cookies, &key);
	if (!revision)
		return 0;
	struct linux_record r = {};
	if (initialize(&r, 0, LS_TCP_RETRANSMIT) && r.revision == *revision) {
		r.object = key;
		r.value = BPF_CORE_READ((struct tcp_sock *)sk, srtt_us) >> 3;
		submit(&r);
	}
	return 0;
}
SEC("raw_tp/tcp_destroy_sock")
int ls_tcp_destroy(struct bpf_raw_tracepoint_args *ctx)
{
	__u64 key = cookie((void *)ctx->args[0]);
	if (key)
		bpf_map_delete_elem(&tcp_cookies, &key);
	return 0;
}

char LICENSE[] SEC("license") = "Dual BSD/GPL";
