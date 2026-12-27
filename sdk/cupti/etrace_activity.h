#pragma once
#include <stdint.h>
#ifdef __cplusplus
extern "C" {
#endif
// Start before the first CUDA operation. One session per process.
int etrace_activity_start(void);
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
#ifdef __cplusplus
}
#endif
