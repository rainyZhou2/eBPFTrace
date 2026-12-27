// SPDX-License-Identifier: GPL-2.0 OR BSD-2-Clause
#pragma once

enum context_action {
	CTX_DEVICE = 1,
	CTX_CREATE,
	CTX_SET,
	CTX_PUSH,
	CTX_POP,
	CTX_DESTROY,
	CTX_RESET,
	CTX_PRIMARY_RESET,
	CTX_CURRENT,
};

struct context_key {
	__u64 process_start;
	__u64 selector;
	__u32 tgid;
	__u32 primary;
};

struct context_lifetime {
	__u64 cookie;
	__u64 drain;
};

struct context_frame {
	struct context_key key;
	__u64 cookie;
};

struct gpu_thread {
	struct context_frame active;
	__u64 drain;
	__u64 birth;
	__u64 sequence;
	__u64 owner;
	__u32 depth;
	__u32 _pad;
};

struct context_call {
	__u64 arg;
	__u64 sp;
	__u32 action;
	__u32 depth;
};

struct frame_slot {
	__u64 owner;
	__u32 depth;
	__u32 _pad;
};

DEFINE_MAP(context_ids, BPF_MAP_TYPE_ARRAY, __u32, __u64, 1);
DEFINE_MAP(gpu_threads, BPF_MAP_TYPE_HASH, __u32, struct gpu_thread, 16384);
DEFINE_MAP(context_calls, BPF_MAP_TYPE_HASH, __u32, struct context_call, 4096);
DEFINE_MAP(gpu_contexts, BPF_MAP_TYPE_HASH, struct context_key, struct context_lifetime, 8192);
DEFINE_MAP(gpu_frames, BPF_MAP_TYPE_LRU_HASH, struct frame_slot, struct context_frame, 16384);

static __always_inline __u64 next_cookie(void) {
	__u32 zero = 0;
	__u64* ids = bpf_map_lookup_elem(&context_ids, &zero);
	return ids ? __sync_fetch_and_add(ids, 1) + 1 : 0;
}

static __always_inline struct gpu_thread* current_gpu(struct task_struct* task) {
	__u32 tid = task->pid;
	struct gpu_thread* state = bpf_map_lookup_elem(&gpu_threads, &tid);
	if (state && state->birth == task->start_time && state->active.cookie) {
		struct context_lifetime* life = bpf_map_lookup_elem(&gpu_contexts, &state->active.key);
		if (life && life->cookie == state->active.cookie) {
			state->drain = life->drain;
			return state;
		}
	}
	record_drop(DROP_GPU_IDENTITY);
	return NULL;
}

static __always_inline void invalidate_gpu(struct gpu_thread* state) {
	if (state) {
		struct context_lifetime* life = bpf_map_lookup_elem(&gpu_contexts, &state->active.key);
		if (life && life->cookie == state->active.cookie)
			bpf_map_delete_elem(&gpu_contexts, &state->active.key);
	}
	record_drop(DROP_GPU_IDENTITY);
}

static __always_inline void forget_gpu_thread(__u32 tid) {
	bpf_map_delete_elem(&gpu_threads, &tid);
	record_drop(DROP_GPU_IDENTITY);
}

SEC("uprobe")
int on_gpu_context_enter(void* ctx) {
	struct task_struct* task = (void*)bpf_get_current_task_btf();
	if (!wanted(task))
		return 0;
	__u32 tid = task->pid;
	struct context_call* prev = bpf_map_lookup_elem(&context_calls, &tid);
	__u64 sp = ((__u64*)ctx)[UPROBE_SP];
	if (prev && sp < prev->sp) {
		prev->depth++;
		return 0;
	}
	if (prev)
		forget_gpu_thread(tid);
	struct context_call call = {
	        .arg = uprobe_arg(ctx, 0),
	        .sp = sp,
	        .action = bpf_get_attach_cookie(ctx),
	        .depth = 1,
	};
	if (bpf_map_update_elem(&context_calls, &tid, &call, BPF_ANY))
		forget_gpu_thread(tid);
	return 0;
}

static __always_inline void pop_context(struct gpu_thread* state) {
	state->active.cookie = 0;
	if (!state->depth)
		return;
	struct frame_slot slot = {.owner = state->owner, .depth = --state->depth};
	struct context_frame* previous = bpf_map_lookup_elem(&gpu_frames, &slot);
	if (previous) {
		state->active = *previous;
		bpf_map_delete_elem(&gpu_frames, &slot);
	} else {
		state->depth = 0;
		record_drop(DROP_GPU_IDENTITY);
	}
}

SEC("uretprobe")
int on_gpu_context_exit(void* ctx) {
	struct task_struct* task = (void*)bpf_get_current_task_btf();
	__u32 tid = task->pid;
	struct context_call* pending = bpf_map_lookup_elem(&context_calls, &tid);
	if (!pending)
		return 0;
	if (pending->depth > 1) {
		pending->depth--;
		return 0;
	}
	struct context_call call = *pending;
	bpf_map_delete_elem(&context_calls, &tid);
	if (call.action != bpf_get_attach_cookie(ctx))
		goto missing;
	if ((__u32)((__u64*)ctx)[UPROBE_RC])
		return 0;

	struct gpu_thread* state = bpf_map_lookup_elem(&gpu_threads, &tid);
	if (!state || state->birth != task->start_time) {
		struct gpu_thread init = {.birth = task->start_time, .owner = next_cookie()};
		if (state)
			record_drop(DROP_GPU_IDENTITY);
		if (!init.owner || bpf_map_update_elem(&gpu_threads, &tid, &init, BPF_ANY))
			goto missing;
		state = bpf_map_lookup_elem(&gpu_threads, &tid);
		if (!state)
			goto missing;
	}
	state->sequence++;
	if (call.action == CTX_POP || (call.action == CTX_SET && !call.arg)) {
		pop_context(state);
		return 0;
	}
	struct context_key key = {
	        .process_start = BPF_CORE_READ(task, group_leader, start_time),
	        .selector = call.arg,
	        .tgid = task->tgid,
	        .primary = call.action == CTX_DEVICE || call.action == CTX_PRIMARY_RESET,
	};
	if (!key.process_start)
		goto missing;
	if (key.primary)
		key.selector = (__u32)call.arg;
	if (call.action == CTX_CREATE || call.action == CTX_CURRENT) {
		if (bpf_probe_read_user(&key.selector, sizeof(key.selector), (void*)call.arg) || !key.selector)
			goto missing;
	}
	if (call.action == CTX_RESET || call.action == CTX_PRIMARY_RESET || call.action == CTX_DESTROY) {
		if (call.action == CTX_RESET)
			key = state->active.key;
		struct context_lifetime* old = bpf_map_lookup_elem(&gpu_contexts, &key);
		if (old && old->cookie == state->active.cookie)
			pop_context(state);
		bpf_map_delete_elem(&gpu_contexts, &key);
		if (call.action != CTX_DESTROY)
			record_drop(DROP_GPU_IDENTITY);
		return 0;
	}

	/* A process-local primary selector is never exported as a physical device ID. */
	struct context_lifetime* id = bpf_map_lookup_elem(&gpu_contexts, &key);
	if (call.action == CTX_CREATE || (!id && call.action == CTX_DEVICE)) {
		struct context_lifetime life = {.cookie = next_cookie()};
		if (id)
			record_drop(DROP_GPU_IDENTITY);
		if (!life.cookie)
			goto missing;
		if (bpf_map_update_elem(&gpu_contexts, &key, &life,
		                        call.action == CTX_CREATE ? BPF_ANY : BPF_NOEXIST) &&
		    call.action == CTX_CREATE)
			goto missing;
		id = bpf_map_lookup_elem(&gpu_contexts, &key);
	}
	if (!id)
		goto missing;
	__u64 cookie = id->cookie;
	if ((call.action == CTX_PUSH || call.action == CTX_CREATE) && state->active.cookie) {
		struct frame_slot slot = {.owner = state->owner, .depth = state->depth};
		if (state->depth >= 64 || bpf_map_update_elem(&gpu_frames, &slot, &state->active, BPF_ANY))
			goto missing;
		state->depth++;
	}
	state->active.key = key;
	state->active.cookie = cookie;
	return 0;
missing:
	forget_gpu_thread(tid);
	return 0;
}
