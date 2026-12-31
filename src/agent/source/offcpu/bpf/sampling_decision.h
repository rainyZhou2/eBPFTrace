// SPDX-License-Identifier: GPL-2.0 OR BSD-2-Clause
#pragma once

#include <linux/types.h>
#include "rate_limit.h"

struct offcpu_sample_decision {
	__u8 required;
	__u8 stack;
	__u8 throttled;
};

static inline __attribute__((always_inline)) __u8 offcpu_cheap_target_possible(__u32 pid, __u32 tgid,
                                                                               __u32 target_tgid) {
	if (pid == 0)
		return 0;
	if (!target_tgid)
		return 1;
	return tgid == target_tgid ? 1 : 0;
}

static inline __attribute__((always_inline)) struct offcpu_sample_decision offcpu_decide_sampling(
        __u8 needed, __u8 traced, __u8 normal_selected, __u8 details_enabled, __u64 now, __u32 normal_rate,
        __u32 traced_rate, __u64* normal_slot, __u64* traced_slot) {
	struct offcpu_sample_decision out = {needed, 0, 0};
	if (!details_enabled || (!traced && !normal_selected))
		return out;
	const __u32 rate = traced ? traced_rate : normal_rate;
	if (!rate) {
		out.stack = 1;
		return out;
	}
	__u64* slot = traced ? traced_slot : normal_slot;
	if (!slot) {
		out.throttled = 1;
		return out;
	}
	if (offcpu_admit(slot, now, rate)) {
		out.stack = 1;
	} else {
		out.throttled = 1;
	}
	return out;
}
