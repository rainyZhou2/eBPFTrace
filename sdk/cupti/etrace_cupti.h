/* SPDX-License-Identifier: Apache-2.0 */
#ifndef ETRACE_CUPTI_H
#define ETRACE_CUPTI_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef enum etrace_cupti_kind {
	ETRACE_CUPTI_API = 1,
	ETRACE_CUPTI_KERNEL = 2,
	ETRACE_CUPTI_MEMCPY = 3,
	ETRACE_CUPTI_SYNC = 4,
	ETRACE_CUPTI_GRAPH = 5,
} etrace_cupti_kind_t;

typedef struct etrace_cupti_record {
	uint64_t correlation_id;
	uint64_t context_id;
	uint64_t stream_id;
	uint64_t start_ns;
	uint64_t end_ns;
	uint32_t device_id;
	uint32_t kind;
	uint32_t flags;
	uint32_t _pad;
} etrace_cupti_record_t;

typedef void (*etrace_cupti_sink_fn)(const etrace_cupti_record_t *records, size_t count, void *user_data);

typedef struct etrace_cupti_stats {
	uint64_t enqueued;
	uint64_t dropped;
	uint64_t flushed;
	int conflict_detected;
} etrace_cupti_stats_t;

int etrace_cupti_init(size_t ring_capacity, etrace_cupti_sink_fn sink, void *user_data);
int etrace_cupti_record_push(const etrace_cupti_record_t *rec);
size_t etrace_cupti_flush(void);
etrace_cupti_stats_t etrace_cupti_stats(void);
void etrace_cupti_mark_conflict(void);
void etrace_cupti_shutdown(void);

#ifdef __cplusplus
}
#endif

#endif
