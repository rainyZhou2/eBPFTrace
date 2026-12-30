#pragma once

#include <linux/types.h>

enum linux_kind {
	LS_IN = 1,
	LS_SLEEP,
	LS_PREEMPT,
	LS_WAKING,
	LS_WAKE,
	LS_NEW,
	LS_FORK,
	LS_EXEC,
	LS_EXIT,
	LS_FUTEX,
	LS_FUTEX_END,
	LS_INIT,
	LS_INIT_END,
	LS_LOCK,
	LS_LOCK_END,
	LS_UNLOCK,
	LS_UNLOCK_END,
	LS_DESTROY,
	LS_DESTROY_END,
	LS_RECLAIM,
	LS_RECLAIM_END,
	LS_ISSUE,
	LS_COMPLETE,
	LS_REQUEUE,
	LS_THROTTLE,
	LS_UNTHROTTLE,
	LS_MIGRATE,
	LS_CGROUP_MOVE,
	LS_PI_PRIORITY,
	LS_RW_INIT,
	LS_RW_INIT_END,
	LS_RW_DESTROY,
	LS_RW_DESTROY_END,
	LS_READ_LOCK,
	LS_READ_LOCK_END,
	LS_WRITE_LOCK,
	LS_WRITE_LOCK_END,
	LS_RW_UNLOCK,
	LS_RW_UNLOCK_END,
	LS_SPIN_INIT,
	LS_SPIN_INIT_END,
	LS_SPIN_DESTROY,
	LS_SPIN_DESTROY_END,
	LS_SPIN_LOCK,
	LS_SPIN_LOCK_END,
	LS_SPIN_UNLOCK,
	LS_SPIN_UNLOCK_END,
	LS_COND_WAIT,
	LS_COND_WAIT_END,
	LS_COND_TIMED,
	LS_COND_TIMED_END,
	LS_COND_SIGNAL,
	LS_COND_SIGNAL_END,
	LS_COND_BROADCAST,
	LS_COND_BROADCAST_END,
	LS_FAULT,
	LS_FAULT_END,
	LS_COMPACT,
	LS_COMPACT_END,
	LS_NUMA,
	LS_NUMA_END,
	LS_MEMCG,
	LS_MEMCG_END,
	LS_BIO_WAIT,
	LS_BIO_WAIT_END,
	LS_BIO_DONE,
	LS_BIO_MERGE,
	LS_IRQ,
	LS_IRQ_END,
	LS_SOFTIRQ,
	LS_SOFTIRQ_END,
	LS_TCP_WAIT,
	LS_TCP_WAIT_END,
	LS_TCP_RETRANSMIT,
	LS_NV_IOCTL,
	LS_NV_IOCTL_END,
	LS_UVM_IOCTL,
	LS_UVM_IOCTL_END,
	LS_UVM_FAULT,
	LS_UVM_FAULT_END,
	LS_KLOCK_WAIT,
	LS_KLOCK_END,
	LS_PCACHE_WAIT,
	LS_PCACHE_END,
	LS_WRITEBACK_WAIT,
	LS_URING_SUBMIT,
	LS_URING_WAIT,
	LS_URING_COMPLETE,
	LS_TCP_SEND_WAIT,
	LS_TCP_SEND_END,
	LS_EPOLL_WAIT,
	LS_EPOLL_END,
	LS_RDMA_CQ_WAIT,
	LS_RDMA_CQ_END,
	LS_RDMA_REG_MR,
	LS_RDMA_REG_MR_END,
	LS_KIND_LIMIT,
};

enum linux_flags {
	LS_PLACED = 1,
	LS_THROTTLED = 2,
	LS_PRIORITY = 4,
	LS_SWITCH_PREEMPT = 8,
	LS_FUTEX_WAITV = 16,
	LS_DETAIL = 32,
	LS_HIERARCHY = 64,
	/* The kernel throttles CFS bandwidth per task (task_struct::throttled
	 * exists): a throttled cfs_rq stays queued and its tasks are dequeued one
	 * by one into limbo when they return to user mode, so overlapping a
	 * throttle no longer proves that a runnable task waited for quota. */
	LS_TASK_THROTTLE_MODEL = 128,
	/* The task switched out into throttle limbo (task_struct::throttled). */
	LS_TASK_THROTTLED = 256,
	/* Kernel lock contention targets current->mm->mmap_lock. */
	LS_MMAP_LOCK = 512,
	/* TCP send buffer wait saw zero peer receive window (snd_wnd == 0). */
	LS_TCP_ZERO_WND = 1024,
	/* TCP send buffer wait was congestion-window constrained (snd_cwnd <= 2). */
	LS_TCP_CWND_LIMITED = 2048,
};

enum { LS_MAX_ANCESTORS = 6 };

enum { LS_MAX_TARGETS = 256, LS_SHARED_TARGET = 0xffffffffU };

/* Shared probes put the attachment-local process generation in the high
 * half of revision. Each policy revision replaces one complete hash value. */
struct linux_target {
	__u64 revision;
	__u64 deep_until_ns;
	__u64 kinds[2];
	__u32 flags;
	__u32 reserved;
};

struct linux_config {
	__u32 target;
	__u32 exclude;
	__u64 revision;
	__u32 flags;
	__u64 deep_until_ns;
};

struct linux_record {
	__u64 ts;
	__u64 start;
	__u64 object;
	__s64 value;
	__u64 cgroup;
	__u64 drops;
	__u64 revision;
	__u32 tgid;
	__u32 tid;
	__u32 cpu;
	__u32 kind;
	__u32 flags;
	__u32 queue_cpu;
	__u32 priority;
	__u32 peer_priority;
	__u64 sequence;
	__u64 peer_start;
	__u64 ancestors[LS_MAX_ANCESTORS];
	__u64 ancestor_generations[LS_MAX_ANCESTORS];
	__u64 cgroup_generation;
};
