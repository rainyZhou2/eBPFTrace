#pragma once

#include <array>
#include <cstddef>
#include <string_view>

#include "agent/source/linux/abi.h"

namespace etrace::agent::linux_source {

inline constexpr auto names = std::to_array<std::string_view>(
        {"sched_base", "futex_sync", "pthread_lock", "vm_reclaim", "block_io", "cgroup_quota", "sched_detail",
         "pthread_sync", "vm_fault", "vm_compaction", "vm_numa", "vm_memcg", "bio_wait", "irq_activity", "tcp_socket"});
enum SourceId : size_t {
	sched,
	futex,
	mutex,
	reclaim,
	block,
	quota_id,
	detail,
	pthread_sync,
	fault,
	compaction,
	numa,
	memcg,
	bio,
	irq,
	tcp
};

constexpr SourceId source_id(unsigned kind) {
	constexpr auto ends = std::to_array<unsigned>({LS_EXIT, LS_FUTEX_END, LS_DESTROY_END, LS_RECLAIM_END,
	                                               LS_REQUEUE, LS_UNTHROTTLE, LS_PI_PRIORITY, LS_COND_BROADCAST_END,
	                                               LS_FAULT_END, LS_COMPACT_END, LS_NUMA_END, LS_MEMCG_END,
	                                               LS_BIO_MERGE, LS_SOFTIRQ_END, LS_TCP_RETRANSMIT});
	static_assert(ends.size() == names.size());
	for (size_t i = 0; i < ends.size(); ++i) {
		if (kind <= ends[i])
			return static_cast<SourceId>(i);
	}
	return static_cast<SourceId>(names.size());
}

}  // namespace etrace::agent::linux_source
