// SPDX-License-Identifier: GPL-2.0 OR BSD-2-Clause
#include <linux/bpf.h>
#include <bpf/bpf_helpers.h>
#include <bpf/bpf_core_read.h>
#include <bpf/bpf_tracing.h>

#include "abi.h"

#if defined(__TARGET_ARCH_x86)
#define ARG0 14
#define ARG1 13
#define ARG2 12
#define RET 10
#define FUTEX_NR 202
#define EPOLL_WAIT_NR 232
#define EPOLL_PWAIT_NR 281
#define EPOLL_PWAIT2_NR 441
#elif defined(__TARGET_ARCH_arm64)
#define ARG0 0
#define ARG1 1
#define ARG2 2
#define RET 0
#define FUTEX_NR 98
#define EPOLL_WAIT_NR 22
#define EPOLL_PWAIT_NR 22
#define EPOLL_PWAIT2_NR 441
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
struct rw_semaphore {
	long count;
};
struct mm_struct {
	struct rw_semaphore mmap_lock;
};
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
	struct mm_struct *mm;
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
	int sk_wmem_queued;
	int sk_sndbuf;
};
struct tcp_sock {
	__u32 srtt_us;
	__u32 snd_wnd;
	__u32 snd_cwnd;
};
struct folio;
struct page;
struct io_ring_ctx;
struct io_cqe {
	__u64 user_data;
};
struct io_kiocb {
	__u8 opcode;
	struct io_cqe cqe;
	struct io_ring_ctx *ctx;
};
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
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, LS_MAX_TARGETS);
	__type(key, __u32);
	__type(value, struct linux_target);
} targets SEC(".maps");

struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, LS_MAX_TARGETS);
	__type(key, __u32);
	__type(value, __u64);
} target_losses SEC(".maps");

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

struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, 8192);
	__type(key, __u64);
	__type(value, struct call_slot);
} driver_calls SEC(".maps");

struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, 4096);
	__type(key, __u64);
	__type(value, struct call_slot);
} uvm_bh_calls SEC(".maps");

struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, 16384);
	__type(key, __u64);
	__type(value, struct call_slot);
} klock_calls SEC(".maps");

struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, 16384);
	__type(key, __u64);
	__type(value, struct call_slot);
} pcache_calls SEC(".maps");

struct uring_key {
	__u64 ctx;
	__u64 user_data;
};

struct uring_req {
	__u64 revision;
	__u64 start;
	__u32 tgid;
	__u32 tid;
};

struct {
	__uint(type, BPF_MAP_TYPE_LRU_HASH);
	__uint(max_entries, 16384);
	__type(key, struct uring_key);
	__type(value, struct uring_req);
} uring_reqs SEC(".maps");

struct epoll_slot {
	__u64 revision;
	__u64 cookie;
};

struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, 16384);
	__type(key, __u64);
	__type(value, struct epoll_slot);
} epoll_calls SEC(".maps");

struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, 16384);
	__type(key, __u64);
	__type(value, struct call_slot);
} tcp_send_calls SEC(".maps");

struct ready_sock_slot {
	__u64 cookie;
	__u64 ts;
};

struct {
	__uint(type, BPF_MAP_TYPE_PERCPU_ARRAY);
	__uint(max_entries, 1);
	__type(key, __u32);
	__type(value, struct ready_sock_slot);
} ready_socks SEC(".maps");

static __always_inline __u64 *loss_count(__u64 revision)
{
	__u32 key = revision >> 32;
	if (key)
		return bpf_map_lookup_elem(&target_losses, &key);
	return bpf_map_lookup_elem(&losses, &key);
}

static __always_inline void drop(__u64 revision)
{
	__u64 *loss = loss_count(revision);
	if (loss)
		__sync_fetch_and_add(loss, 1);
}

static __always_inline void submit(struct linux_record *r)
{
	__u64 *loss = loss_count(r->revision);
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
		drop(r->revision);
}

static __always_inline int initialize(struct linux_record *r, struct task_struct *t, __u32 kind)
{
	__u32 key = 0;
	struct linux_config *cfg = bpf_map_lookup_elem(&control, &key);
	if (!cfg || !cfg->revision)
		return 0;
	__u64 until = cfg->deep_until_ns;
	r->flags = cfg->flags;
	r->revision = cfg->revision;
	if (cfg->target == LS_SHARED_TARGET) {
		if (!t || kind >= LS_KIND_LIMIT)
			return 0;
		r->tgid = BPF_CORE_READ(t, tgid);
		struct linux_target *target = bpf_map_lookup_elem(&targets, &r->tgid);
		if (!target || !(target->kinds[(kind >> 6) & 1] & (1ULL << (kind & 63))))
			return 0;
		r->revision = target->revision;
		until = target->deep_until_ns;
		r->flags = target->flags;
	} else if (t) {
		r->tgid = BPF_CORE_READ(t, tgid);
		if (!r->tgid || (cfg->target && cfg->target != r->tgid) || r->tgid == cfg->exclude)
			return 0;
	}
	r->ts = bpf_ktime_get_ns();
	r->cpu = bpf_get_smp_processor_id();
	r->kind = kind;
	/* Keep only the scheduler baseline if userspace stops renewing probes. */
	if (r->ts >= until) {
		if (kind > LS_EXIT)
			return 0;
		r->flags = 0;
	}
	if (!t)
		return 1;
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
int ls_waking(struct bpf_raw_tracepoint_args *ctx)
{
	struct task_struct *t = (void *)ctx->args[0];
	if (t) {
		__u64 id = ((__u64)(__u32)BPF_CORE_READ(t, tgid) << 32) | (__u32)BPF_CORE_READ(t, pid);
		struct epoll_slot *ep = bpf_map_lookup_elem(&epoll_calls, &id);
		if (ep && !ep->cookie) {
			__u32 zero = 0;
			struct ready_sock_slot *rs = bpf_map_lookup_elem(&ready_socks, &zero);
			__u64 now = bpf_ktime_get_ns();
			if (rs && rs->cookie && now >= rs->ts && now - rs->ts < 50000ULL)
				ep->cookie = rs->cookie;
		}
	}
	return task_event(t, LS_WAKING);
}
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
	bpf_map_delete_elem(&driver_calls, &id);
	bpf_map_delete_elem(&klock_calls, &id);
	bpf_map_delete_elem(&pcache_calls, &id);
	bpf_map_delete_elem(&epoll_calls, &id);
	bpf_map_delete_elem(&tcp_send_calls, &id);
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
	if (ctx->args[1] == 449) {
		r.flags |= LS_FUTEX_WAITV;
	} else {
		if (bpf_probe_read_kernel(&r.object, sizeof(r.object), &regs[ARG0]) ||
		    bpf_probe_read_kernel(&r.value, sizeof(r.value), &regs[ARG1])) {
			drop(r.revision);
			return 0;
		}
	}
	__u64 id = bpf_get_current_pid_tgid();
	if (bpf_map_update_elem(&futex_calls, &id, &r.revision, BPF_ANY))
		drop(r.revision);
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
			drop(r.revision);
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
	if (!cfg || !cfg->revision || bpf_ktime_get_ns() >= cfg->deep_until_ns)
		return 0;
	__u64 pid = bpf_get_current_pid_tgid();
	struct call_slot state = {.revision = cfg->revision, .address = regs[ARG0]};
	if (bpf_map_update_elem(&cfs_calls, &pid, &state, BPF_ANY))
		drop(state.revision);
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
		drop(r.revision);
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
		drop(r.revision);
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

static __always_inline int driver_ioctl_enter(__u64 *regs, __u32 kind, __u64 mask)
{
	struct linux_record r = {};
	if (!initialize(&r, (void *)bpf_get_current_task(), kind))
		return 0;
	__u64 cmd = (__u32)regs[ARG1];
	r.object = cmd & mask;
	r.value = (__s64)cmd;
	__u64 id = bpf_get_current_pid_tgid();
	struct call_slot slot = { .revision = r.revision, .address = r.object };
	if (bpf_map_update_elem(&driver_calls, &id, &slot, BPF_ANY))
		drop(r.revision);
	else
		submit(&r);
	return 0;
}

static __always_inline int driver_ioctl_exit(__u64 *regs, __u32 kind)
{
	__u64 id = bpf_get_current_pid_tgid();
	struct call_slot *slot = bpf_map_lookup_elem(&driver_calls, &id);
	if (!slot)
		return 0;
	struct linux_record r = {};
	if (initialize(&r, (void *)bpf_get_current_task(), kind) && slot->revision == r.revision) {
		r.object = slot->address;
		r.value = (long)regs[RET];
		submit(&r);
	}
	bpf_map_delete_elem(&driver_calls, &id);
	return 0;
}

SEC("kprobe/nvidia_unlocked_ioctl")
int ls_nv_ioctl(__u64 *regs) { return driver_ioctl_enter(regs, LS_NV_IOCTL, 0xffULL); }
SEC("kretprobe/nvidia_unlocked_ioctl")
int ls_nv_ioctl_end(__u64 *regs) { return driver_ioctl_exit(regs, LS_NV_IOCTL_END); }

SEC("kprobe/uvm_ioctl")
int ls_uvm_ioctl(__u64 *regs) { return driver_ioctl_enter(regs, LS_UVM_IOCTL, 0xffffULL); }
SEC("kretprobe/uvm_ioctl")
int ls_uvm_ioctl_end(__u64 *regs) { return driver_ioctl_exit(regs, LS_UVM_IOCTL_END); }

/* UVM replayable GPU page faults are serviced on kernel bottom-half worker
 * threads (tgid == 0), so pass task = NULL to record host-wide GPU fault
 * service windows during targeted diagnosis. Attached dynamically to
 * replayable_faults_isr_bottom_half_entry (or uvm_gpu_service_replayable_faults). */
SEC("kprobe")
int ls_uvm_fault(__u64 *regs)
{
	struct linux_record r = {};
	if (!initialize(&r, 0, LS_UVM_FAULT))
		return 0;
	__u64 id = bpf_get_current_pid_tgid();
	r.object = regs[ARG0];
	struct call_slot slot = { .revision = r.revision, .address = r.object };
	if (bpf_map_update_elem(&uvm_bh_calls, &id, &slot, BPF_ANY))
		drop(r.revision);
	else
		submit(&r);
	return 0;
}

SEC("kretprobe")
int ls_uvm_fault_end(void *ctx)
{
	(void)ctx;
	__u64 id = bpf_get_current_pid_tgid();
	struct call_slot *slot = bpf_map_lookup_elem(&uvm_bh_calls, &id);
	if (!slot)
		return 0;
	struct linux_record r = {};
	if (initialize(&r, 0, LS_UVM_FAULT_END) && slot->revision == r.revision) {
		r.object = slot->address;
		submit(&r);
	}
	bpf_map_delete_elem(&uvm_bh_calls, &id);
	return 0;
}

SEC("raw_tp/contention_begin")
int ls_klock_begin(struct bpf_raw_tracepoint_args *ctx)
{
	struct task_struct *t = (void *)bpf_get_current_task();
	struct linux_record r = {};
	if (!initialize(&r, t, LS_KLOCK_WAIT))
		return 0;
	__u64 lock_addr = ctx->args[0];
	r.object = lock_addr;
	r.value = (__u32)ctx->args[1];
	if (bpf_core_field_exists(t->mm)) {
		struct mm_struct *mm = BPF_CORE_READ(t, mm);
		if (mm && bpf_core_field_exists(struct mm_struct, mmap_lock) &&
		    (__u64)mm + bpf_core_field_offset(struct mm_struct, mmap_lock) == lock_addr)
			r.flags |= LS_MMAP_LOCK;
	}
	__u64 id = bpf_get_current_pid_tgid();
	struct call_slot slot = { .revision = r.revision, .address = lock_addr };
	if (bpf_map_update_elem(&klock_calls, &id, &slot, BPF_ANY))
		drop(r.revision);
	else
		submit(&r);
	return 0;
}

SEC("raw_tp/contention_end")
int ls_klock_end(struct bpf_raw_tracepoint_args *ctx)
{
	__u64 id = bpf_get_current_pid_tgid();
	struct call_slot *slot = bpf_map_lookup_elem(&klock_calls, &id);
	if (!slot)
		return 0;
	struct linux_record r = {};
	if (initialize(&r, (void *)bpf_get_current_task(), LS_KLOCK_END) &&
	    slot->revision == r.revision && slot->address == ctx->args[0]) {
		r.object = slot->address;
		r.value = (int)ctx->args[1];
		submit(&r);
	}
	bpf_map_delete_elem(&klock_calls, &id);
	return 0;
}

static __always_inline int pcache_enter(__u64 folio_addr, int bit_nr)
{
	struct linux_record r = {};
	if (!initialize(&r, (void *)bpf_get_current_task(), LS_PCACHE_WAIT))
		return 0;
	r.object = folio_addr;
	r.value = bit_nr;
	__u64 id = bpf_get_current_pid_tgid();
	struct call_slot slot = { .revision = r.revision, .address = folio_addr };
	if (bpf_map_update_elem(&pcache_calls, &id, &slot, BPF_ANY))
		drop(r.revision);
	else
		submit(&r);
	return 0;
}

static __always_inline int pcache_exit(int ret)
{
	__u64 id = bpf_get_current_pid_tgid();
	struct call_slot *slot = bpf_map_lookup_elem(&pcache_calls, &id);
	if (!slot)
		return 0;
	struct linux_record r = {};
	if (initialize(&r, (void *)bpf_get_current_task(), LS_PCACHE_END) && slot->revision == r.revision) {
		r.object = slot->address;
		r.value = ret;
		submit(&r);
	}
	bpf_map_delete_elem(&pcache_calls, &id);
	return 0;
}

SEC("fentry/folio_wait_bit")
int BPF_PROG(ls_folio_wait_entry, struct folio *folio, int bit_nr)
{
	return pcache_enter((__u64)folio, bit_nr);
}
SEC("fexit/folio_wait_bit")
int BPF_PROG(ls_folio_wait_exit, struct folio *folio, int bit_nr)
{
	(void)folio;
	(void)bit_nr;
	return pcache_exit(0);
}
SEC("fentry/folio_wait_bit_killable")
int BPF_PROG(ls_folio_kill_entry, struct folio *folio, int bit_nr)
{
	return pcache_enter((__u64)folio, bit_nr);
}
SEC("fexit/folio_wait_bit_killable")
int BPF_PROG(ls_folio_kill_exit, struct folio *folio, int bit_nr, int ret)
{
	(void)folio;
	(void)bit_nr;
	return pcache_exit(ret);
}

SEC("kprobe")
int ls_page_wait(__u64 *regs) { return pcache_enter(regs[ARG0], (int)regs[ARG1]); }
SEC("kretprobe")
int ls_page_wait_end(void *ctx)
{
	(void)ctx;
	return pcache_exit(0);
}
SEC("kprobe")
int ls_page_kill(__u64 *regs) { return pcache_enter(regs[ARG0], (int)regs[ARG1]); }
SEC("kretprobe")
int ls_page_kill_end(__u64 *regs) { return pcache_exit((int)regs[RET]); }

SEC("raw_tp/balance_dirty_pages")
int ls_dirty_pages(struct bpf_raw_tracepoint_args *ctx)
{
	return current_event(LS_WRITEBACK_WAIT, ctx->args[3], (__s64)ctx->args[1]);
}

static __always_inline int uring_submit(__u64 ring_ctx, __u64 user_data, __u8 opcode)
{
	if (!ring_ctx)
		return 0;
	struct linux_record r = {};
	if (!initialize(&r, (void *)bpf_get_current_task(), LS_URING_SUBMIT))
		return 0;
	r.object = ring_ctx;
	r.sequence = user_data;
	r.value = opcode;
	struct uring_key key = {};
	key.ctx = ring_ctx;
	key.user_data = user_data;
	struct uring_req req = {};
	req.revision = r.revision;
	req.start = r.start;
	req.tgid = r.tgid;
	req.tid = r.tid;
	if (bpf_map_update_elem(&uring_reqs, &key, &req, BPF_ANY))
		drop(r.revision);
	else
		submit(&r);
	return 0;
}

static __always_inline int uring_complete(__u64 ring_ctx, __u64 user_data, int res)
{
	struct uring_key key = {};
	key.ctx = ring_ctx;
	key.user_data = user_data;
	struct uring_req *req = bpf_map_lookup_elem(&uring_reqs, &key);
	if (!req)
		return 0;
	struct linux_record r = {};
	if (initialize(&r, 0, LS_URING_COMPLETE) && req->revision == r.revision) {
		r.tgid = req->tgid;
		r.tid = req->tid;
		r.start = req->start;
		r.object = ring_ctx;
		r.sequence = user_data;
		r.value = res;
		submit(&r);
	}
	bpf_map_delete_elem(&uring_reqs, &key);
	return 0;
}

SEC("raw_tp/io_uring_submit_req")
int ls_uring_submit_req(struct bpf_raw_tracepoint_args *ctx)
{
	struct io_kiocb *req = (void *)ctx->args[0];
	if (!req)
		return 0;
	return uring_submit((__u64)BPF_CORE_READ(req, ctx), BPF_CORE_READ(req, cqe.user_data),
			    BPF_CORE_READ(req, opcode));
}

SEC("raw_tp/io_uring_submit_sqe")
int ls_uring_submit_sqe(struct bpf_raw_tracepoint_args *ctx)
{
	return uring_submit(ctx->args[0], ctx->args[3], (__u8)ctx->args[2]);
}

SEC("raw_tp/io_uring_cqring_wait")
int ls_uring_wait(struct bpf_raw_tracepoint_args *ctx)
{
	return current_event(LS_URING_WAIT, ctx->args[0], (int)ctx->args[1]);
}

SEC("raw_tp/io_uring_complete")
int ls_uring_complete_v2(struct bpf_raw_tracepoint_args *ctx)
{
	return uring_complete(ctx->args[0], ctx->args[2], (int)ctx->args[3]);
}

SEC("raw_tp/io_uring_complete")
int ls_uring_complete_v1(struct bpf_raw_tracepoint_args *ctx)
{
	return uring_complete(ctx->args[0], ctx->args[1], (int)ctx->args[2]);
}

static __always_inline int tcp_send_enter(struct sock *sk)
{
	struct linux_record r = {};
	if (!initialize(&r, (void *)bpf_get_current_task(), LS_TCP_SEND_WAIT) ||
	    BPF_CORE_READ(sk, sk_protocol) != 6)
		return 0;
	__u64 ck = cookie(sk);
	r.object = ck;
	r.value = BPF_CORE_READ((struct tcp_sock *)sk, srtt_us) >> 3;
	__u32 snd_wnd = bpf_core_field_exists(((struct tcp_sock *)sk)->snd_wnd)
				? BPF_CORE_READ((struct tcp_sock *)sk, snd_wnd)
				: 1;
	__u32 snd_cwnd = bpf_core_field_exists(((struct tcp_sock *)sk)->snd_cwnd)
				 ? BPF_CORE_READ((struct tcp_sock *)sk, snd_cwnd)
				 : 10;
	if (snd_wnd == 0)
		r.flags |= LS_TCP_ZERO_WND;
	else if (snd_cwnd <= 2)
		r.flags |= LS_TCP_CWND_LIMITED;
	r.sequence = ((__u64)snd_wnd << 32) | snd_cwnd;
	__u64 id = bpf_get_current_pid_tgid();
	struct call_slot slot = { .revision = r.revision, .address = ck };
	if ((ck && bpf_map_update_elem(&tcp_cookies, &ck, &r.revision, BPF_ANY)) ||
	    bpf_map_update_elem(&tcp_send_calls, &id, &slot, BPF_ANY))
		drop(r.revision);
	else
		submit(&r);
	return 0;
}

static __always_inline int tcp_send_exit(int ret)
{
	__u64 id = bpf_get_current_pid_tgid();
	struct call_slot *slot = bpf_map_lookup_elem(&tcp_send_calls, &id);
	if (!slot)
		return 0;
	struct linux_record r = {};
	if (initialize(&r, (void *)bpf_get_current_task(), LS_TCP_SEND_END) && slot->revision == r.revision) {
		r.object = slot->address;
		r.value = ret;
		submit(&r);
	}
	bpf_map_delete_elem(&tcp_send_calls, &id);
	return 0;
}

static __always_inline int note_sock_ready(struct sock *sk)
{
	if (!sk || BPF_CORE_READ(sk, sk_protocol) != 6)
		return 0;
	__u64 ck = cookie(sk);
	if (!ck)
		return 0;
	__u32 zero = 0;
	struct ready_sock_slot *rs = bpf_map_lookup_elem(&ready_socks, &zero);
	if (rs) {
		rs->cookie = ck;
		rs->ts = bpf_ktime_get_ns();
	}
	return 0;
}

SEC("fentry/sk_stream_wait_memory")
int BPF_PROG(ls_tcp_send_entry, struct sock *sk) { return tcp_send_enter(sk); }
SEC("fexit/sk_stream_wait_memory")
int BPF_PROG(ls_tcp_send_exit, struct sock *sk, long *timeo_p, int ret)
{
	(void)sk;
	(void)timeo_p;
	return tcp_send_exit(ret);
}
SEC("fentry/sock_def_readable")
int BPF_PROG(ls_sock_ready_entry, struct sock *sk) { return note_sock_ready(sk); }

SEC("kprobe/sk_stream_wait_memory")
int ls_tcp_send(__u64 *regs) { return tcp_send_enter((void *)regs[ARG0]); }
SEC("kretprobe/sk_stream_wait_memory")
int ls_tcp_send_end(__u64 *regs) { return tcp_send_exit((int)regs[RET]); }
SEC("kprobe/sock_def_readable")
int ls_sock_ready(__u64 *regs) { return note_sock_ready((void *)regs[ARG0]); }

SEC("raw_tp/sys_enter")
int ls_epoll_enter(struct bpf_raw_tracepoint_args *ctx)
{
	long nr = ctx->args[1];
	if (nr != EPOLL_WAIT_NR && nr != EPOLL_PWAIT_NR && nr != EPOLL_PWAIT2_NR)
		return 0;
	struct linux_record r = {};
	if (!initialize(&r, (void *)bpf_get_current_task(), LS_EPOLL_WAIT))
		return 0;
	__u64 *regs = (void *)ctx->args[0];
	if (bpf_probe_read_kernel(&r.object, sizeof(r.object), &regs[ARG0])) {
		drop(r.revision);
		return 0;
	}
	__u64 id = bpf_get_current_pid_tgid();
	struct epoll_slot slot = {};
	slot.revision = r.revision;
	if (bpf_map_update_elem(&epoll_calls, &id, &slot, BPF_ANY))
		drop(r.revision);
	else
		submit(&r);
	return 0;
}

SEC("raw_tp/sys_exit")
int ls_epoll_exit(struct bpf_raw_tracepoint_args *ctx)
{
	__u64 id = bpf_get_current_pid_tgid();
	struct epoll_slot *slot = bpf_map_lookup_elem(&epoll_calls, &id);
	if (!slot)
		return 0;
	struct linux_record r = {};
	if (initialize(&r, (void *)bpf_get_current_task(), LS_EPOLL_END) && slot->revision == r.revision) {
		r.object = slot->cookie;
		r.value = ctx->args[1];
		submit(&r);
	}
	bpf_map_delete_elem(&epoll_calls, &id);
	return 0;
}

SEC("uprobe")
int ls_rdma_verbs(__u64 *regs)
{
	struct linux_record r = {};
	__u32 kind = bpf_get_attach_cookie(regs);
	if (!initialize(&r, (void *)bpf_get_current_task(), kind))
		return 0;
	if (kind == LS_RDMA_CQ_WAIT) {
		r.object = regs[ARG0];
	} else if (kind == LS_RDMA_REG_MR) {
		r.object = regs[ARG1];
		r.sequence = regs[ARG2];
	} else if (kind == LS_RDMA_CQ_END) {
		r.value = (int)regs[RET];
	} else if (kind == LS_RDMA_REG_MR_END) {
		r.value = regs[RET] ? 0 : -1;
	}
	submit(&r);
	return 0;
}

char LICENSE[] SEC("license") = "Dual BSD/GPL";
