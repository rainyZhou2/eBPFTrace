/* SPDX-License-Identifier: Apache-2.0 */
#include "etrace_nccl_profiler.h"

#include <pthread.h>

static struct {
	pthread_mutex_t mu;
	etrace_nccl_emit_fn emit;
	void *ctx;
	int active;
} g_nccl = {
	.mu = PTHREAD_MUTEX_INITIALIZER,
};

int etrace_nccl_profiler_init(etrace_nccl_emit_fn emit, void *ctx) {
	if (!emit) {
		return -1;
	}
	pthread_mutex_lock(&g_nccl.mu);
	g_nccl.emit = emit;
	g_nccl.ctx = ctx;
	g_nccl.active = 1;
	pthread_mutex_unlock(&g_nccl.mu);
	return 0;
}

int etrace_nccl_profiler_record(const etrace_nccl_event_t *ev) {
	if (!ev || ev->group_uuid[0] == '\0' || ev->membership_epoch == 0) {
		return -1;
	}
	pthread_mutex_lock(&g_nccl.mu);
	etrace_nccl_emit_fn fn = g_nccl.active ? g_nccl.emit : NULL;
	void *ctx = g_nccl.ctx;
	pthread_mutex_unlock(&g_nccl.mu);
	if (!fn) {
		return -1;
	}
	fn(ev, ctx);
	return 0;
}

void etrace_nccl_profiler_shutdown(void) {
	pthread_mutex_lock(&g_nccl.mu);
	g_nccl.active = 0;
	g_nccl.emit = NULL;
	g_nccl.ctx = NULL;
	pthread_mutex_unlock(&g_nccl.mu);
}
