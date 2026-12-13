/* SPDX-License-Identifier: Apache-2.0 */
#ifndef ETRACE_NCCL_PROFILER_H
#define ETRACE_NCCL_PROFILER_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef enum etrace_nccl_phase {
	ETRACE_NCCL_HOST_ARRIVAL = 1,
	ETRACE_NCCL_ENQUEUED = 2,
	ETRACE_NCCL_DEVICE_READY = 3,
	ETRACE_NCCL_TRANSFER = 4,
	ETRACE_NCCL_DEVICE_COMPLETE = 5,
} etrace_nccl_phase_t;

typedef struct etrace_nccl_event {
	char group_uuid[64];
	uint64_t membership_epoch;
	uint64_t sequence;
	uint32_t rank;
	uint32_t phase;
	char operation[32];
	char dtype[16];
	uint64_t count;
	uint64_t bytes;
	uint64_t ts_ns;
} etrace_nccl_event_t;

typedef void (*etrace_nccl_emit_fn)(const etrace_nccl_event_t *ev, void *ctx);

int etrace_nccl_profiler_init(etrace_nccl_emit_fn emit, void *ctx);
int etrace_nccl_profiler_record(const etrace_nccl_event_t *ev);
void etrace_nccl_profiler_shutdown(void);

#ifdef __cplusplus
}
#endif

#endif
