// SPDX-License-Identifier: GPL-2.0 OR BSD-2-Clause
#pragma once

#include <linux/types.h>

enum offcpu_traffic {
	WAIT_ENTERED,
	EVENT_ATTEMPTED,
	EVENT_LOST,
	TRACE_PRESENT,
	TRACE_THROTTLED,
	STACK_THROTTLED,
	STACK_CAPTURED,
	DURATION_FILTERED,
	EVENT_SUBMITTED,
	TRAFFIC_COUNT
};

/* The theoretical arrival time is shared across CPUs. A contested slot can
 * only shed work, never borrow beyond the 100 ms burst allowance. */
static inline __attribute__((always_inline)) int offcpu_admit(__u64* slot, __u64 now, __u32 rate) {
	if (!rate)
		return 1;
	const __u64 period = (1000000000ULL + rate - 1) / rate;
	const __u64 burst = period * (rate >= 10 ? rate / 10 : 1);
#ifdef __cplusplus
	__u64 previous = __atomic_load_n(slot, __ATOMIC_RELAXED);
#else
	__u64 previous = *slot;
#pragma unroll
#endif
	for (int i = 0; i < 4; i++) {
		__u64 next = (previous > now ? previous : now) + period;
		if (next < previous || next < now || next - now > burst)
			return 0;
		__u64 current = __sync_val_compare_and_swap(slot, previous, next);
		if (current == previous)
			return 1;
		previous = current;
	}
	return 0;
}
