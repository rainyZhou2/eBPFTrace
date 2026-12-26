#pragma once

#include <array>
#include <cstddef>
#include <string_view>

#include "agent/source/linux/abi.h"

namespace etrace::agent::linux_source {

inline constexpr auto names = std::to_array<std::string_view>(
        {"sched_base",   "futex_sync",     "pthread_lock", "vm_reclaim",   "block_io",   "cgroup_quota",
         "sched_detail", "pthread_rwlock", "pthread_spin", "pthread_cond", "vm_fault",   "vm_compaction",
         "vm_numa",      "vm_memcg",       "bio_wait",     "irq_activity", "tcp_socket", "nvidia_driver",
         "gpu_uvm",      "kernel_lock",    "page_cache",   "io_uring",     "net_epoll",  "rdma_verbs"});
enum SourceId : size_t {
	sched,
	futex,
	mutex,
	reclaim,
	block,
	quota_id,
	detail,
	rwlock,
	spinlock,
	condvar,
	fault,
	compaction,
	numa,
	memcg,
	bio,
	irq,
	tcp,
	nvidia_rm,
	uvm,
	klock,
	pcache,
	uring,
	net_io,
	rdma_id
};

inline constexpr std::string_view sync_alias = "pthread_sync";
inline constexpr std::array sync_groups{rwlock, spinlock, condvar};

constexpr SourceId source_id(unsigned kind) {
	constexpr auto ends = std::to_array<unsigned>(
	        {LS_EXIT,           LS_FUTEX_END,      LS_DESTROY_END,   LS_RECLAIM_END,     LS_REQUEUE,
	         LS_UNTHROTTLE,     LS_PI_PRIORITY,    LS_RW_UNLOCK_END, LS_SPIN_UNLOCK_END, LS_COND_BROADCAST_END,
	         LS_FAULT_END,      LS_COMPACT_END,    LS_NUMA_END,      LS_MEMCG_END,       LS_BIO_MERGE,
	         LS_SOFTIRQ_END,    LS_TCP_RETRANSMIT, LS_NV_IOCTL_END,  LS_UVM_FAULT_END,   LS_KLOCK_END,
	         LS_WRITEBACK_WAIT, LS_URING_COMPLETE, LS_EPOLL_END,     LS_RDMA_REG_MR_END});
	static_assert(ends.size() == names.size());
	for (size_t i = 0; i < ends.size(); ++i) {
		if (kind <= ends[i])
			return static_cast<SourceId>(i);
	}
	return static_cast<SourceId>(names.size());
}

}  // namespace etrace::agent::linux_source
