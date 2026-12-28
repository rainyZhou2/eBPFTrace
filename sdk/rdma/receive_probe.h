/* SPDX-License-Identifier: Apache-2.0 */
#pragma once
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif
struct etrace_receive_tag {
	uint64_t epoch;
	char value[128];
};
typedef int (*etrace_receive_probe)(int device, uint32_t qp, uint64_t wr, struct etrace_receive_tag* out);
// Exported by the NCCL profiler. Consumed only by the immediately following matching receive post.
int etrace_nccl_take_receive(int device, uint32_t qp, uint64_t wr, struct etrace_receive_tag* out);
#ifdef __cplusplus
}
#endif
