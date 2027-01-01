#pragma once
#include <stdint.h>
#ifdef __cplusplus
extern "C" {
#endif
// Start before the first CUDA operation. One session per process.
int etrace_activity_start(void);
// Device intervals only. No coverage receipts, API, synchronization or causal evidence.
int etrace_activity_start_timing_v1(void);
// Call once after CUDA driver initialization. Disabled unless explicitly requested.
int etrace_activity_enable_uvm(uint32_t ttl_seconds);
// Only for measured device progress intervals in the same calibrated Unix clock as CUPTI.
int etrace_activity_communication_progress(uint32_t device, uint32_t context, uint64_t begin_ns, uint64_t end_ns);
int etrace_activity_flush(void);
int etrace_activity_stop(void);
uint64_t etrace_activity_dropped(void);
int etrace_activity_push(uint64_t id);
int etrace_activity_pop(uint64_t id);
int etrace_activity_nccl_enter(uint64_t id);
int etrace_activity_nccl_exit(uint64_t id);
int etrace_activity_current_device_uuid(char out_hex33[33]);
typedef struct etrace_submission_scope {
	uint32_t context, stream;
	uint64_t generation;
	char session[33], device_uuid[33];
} etrace_submission_scope;
// Pair on one thread. Only a single live stream observed in successful submissions can be returned.
uint64_t etrace_activity_submission_begin(void);
int etrace_activity_submission_end(uint64_t token, etrace_submission_scope* scope);
#ifdef __cplusplus
}
#endif
