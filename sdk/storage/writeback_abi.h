// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <linux/types.h>

enum { etrace_max_vectors = 16 };
struct etrace_write {
	__u64 inode;
	__u32 device, owner, page_size;
};
struct etrace_dirty {
	struct etrace_write file;
	__u64 index, dirty_ns, writeback_ns;
};
struct etrace_bio {
	__u64 submit_ns, complete_ns;
	__u32 count, error;
	struct etrace_dirty pages[etrace_max_vectors];
};
