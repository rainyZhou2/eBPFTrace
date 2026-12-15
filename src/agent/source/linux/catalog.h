#pragma once

#include <array>
#include <cstddef>
#include <string_view>

#include "agent/source/linux/abi.h"

namespace etrace::agent::linux_source {

inline constexpr std::array<std::string_view, 6> names = {"sched_base", "futex_sync", "pthread_lock",
                                                          "vm_reclaim", "block_io",   "cgroup_quota"};
enum SourceId : size_t { sched, futex, mutex, reclaim, block, quota_id };

constexpr SourceId source_id(unsigned kind) {
	if (kind <= LS_EXIT)
		return sched;
	if (kind <= LS_FUTEX_END)
		return futex;
	if (kind <= LS_DESTROY_END)
		return mutex;
	if (kind <= LS_RECLAIM_END)
		return reclaim;
	if (kind <= LS_REQUEUE)
		return block;
	return quota_id;
}

}  // namespace etrace::agent::linux_source
