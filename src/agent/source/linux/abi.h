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
};

struct linux_config {
	__u32 target;
	__u32 exclude;
	__u64 revision;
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
};
