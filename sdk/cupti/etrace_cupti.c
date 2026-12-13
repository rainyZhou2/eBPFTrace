/* SPDX-License-Identifier: Apache-2.0 */
#include "etrace_cupti.h"

#include <pthread.h>
#include <stdlib.h>
#include <string.h>

static struct {
	pthread_mutex_t mu;
	etrace_cupti_record_t *ring;
	size_t capacity;
	size_t head;
	size_t count;
	etrace_cupti_sink_fn sink;
	void *user_data;
	etrace_cupti_stats_t stats;
	int initialized;
} g_cupti = {
	.mu = PTHREAD_MUTEX_INITIALIZER,
};

int etrace_cupti_init(size_t ring_capacity, etrace_cupti_sink_fn sink, void *user_data) {
	if (ring_capacity == 0 || !sink) {
		return -1;
	}
	pthread_mutex_lock(&g_cupti.mu);
	if (g_cupti.initialized) {
		pthread_mutex_unlock(&g_cupti.mu);
		return 0;
	}
	g_cupti.ring = (etrace_cupti_record_t *)calloc(ring_capacity, sizeof(etrace_cupti_record_t));
	if (!g_cupti.ring) {
		pthread_mutex_unlock(&g_cupti.mu);
		return -1;
	}
	g_cupti.capacity = ring_capacity;
	g_cupti.head = 0;
	g_cupti.count = 0;
	g_cupti.sink = sink;
	g_cupti.user_data = user_data;
	memset(&g_cupti.stats, 0, sizeof(g_cupti.stats));
	g_cupti.initialized = 1;
	pthread_mutex_unlock(&g_cupti.mu);
	return 0;
}

int etrace_cupti_record_push(const etrace_cupti_record_t *rec) {
	if (!rec) {
		return -1;
	}
	pthread_mutex_lock(&g_cupti.mu);
	if (!g_cupti.initialized || g_cupti.stats.conflict_detected) {
		pthread_mutex_unlock(&g_cupti.mu);
		return -1;
	}
	if (g_cupti.count >= g_cupti.capacity) {
		g_cupti.stats.dropped++;
		pthread_mutex_unlock(&g_cupti.mu);
		return -1;
	}
	size_t tail = (g_cupti.head + g_cupti.count) % g_cupti.capacity;
	g_cupti.ring[tail] = *rec;
	g_cupti.count++;
	g_cupti.stats.enqueued++;
	pthread_mutex_unlock(&g_cupti.mu);
	return 0;
}

size_t etrace_cupti_flush(void) {
	etrace_cupti_record_t batch[128];
	size_t total = 0;
	for (;;) {
		size_t n = 0;
		etrace_cupti_sink_fn sink = NULL;
		void *user_data = NULL;
		pthread_mutex_lock(&g_cupti.mu);
		if (!g_cupti.initialized || g_cupti.count == 0) {
			pthread_mutex_unlock(&g_cupti.mu);
			break;
		}
		sink = g_cupti.sink;
		user_data = g_cupti.user_data;
		while (n < 128 && g_cupti.count > 0) {
			batch[n++] = g_cupti.ring[g_cupti.head];
			g_cupti.head = (g_cupti.head + 1) % g_cupti.capacity;
			g_cupti.count--;
		}
		g_cupti.stats.flushed += n;
		pthread_mutex_unlock(&g_cupti.mu);
		if (sink && n > 0) {
			sink(batch, n, user_data);
		}
		total += n;
	}
	return total;
}

etrace_cupti_stats_t etrace_cupti_stats(void) {
	pthread_mutex_lock(&g_cupti.mu);
	etrace_cupti_stats_t s = g_cupti.stats;
	pthread_mutex_unlock(&g_cupti.mu);
	return s;
}

void etrace_cupti_mark_conflict(void) {
	pthread_mutex_lock(&g_cupti.mu);
	g_cupti.stats.conflict_detected = 1;
	pthread_mutex_unlock(&g_cupti.mu);
}

void etrace_cupti_shutdown(void) {
	etrace_cupti_flush();
	pthread_mutex_lock(&g_cupti.mu);
	free(g_cupti.ring);
	g_cupti.ring = NULL;
	g_cupti.capacity = 0;
	g_cupti.head = 0;
	g_cupti.count = 0;
	g_cupti.initialized = 0;
	pthread_mutex_unlock(&g_cupti.mu);
}
