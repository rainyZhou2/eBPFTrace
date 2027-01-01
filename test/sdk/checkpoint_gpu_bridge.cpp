// SPDX-License-Identifier: Apache-2.0
#include <cassert>
#include <cstdlib>
#include <cstring>
#include <string_view>
#include "etrace_activity.h"

namespace {
thread_local uint64_t active = 0;
thread_local bool observing = false;
bool mode(std::string_view value) {
	return std::getenv("TEST_GPU_SCOPE") == value;
}
}  // namespace

extern "C" uint64_t etrace_activity_submission_begin() {
	assert(!active && !observing);
	observing = true;
	return 17;
}

extern "C" int etrace_activity_current_device_uuid(char uuid[33]) {
	std::memset(uuid, 'a', 32);
	uuid[32] = 0;
	return mode("missing_gpu") ? -1 : 0;
}

extern "C" int etrace_activity_push(uint64_t id) {
	assert(observing && id && !active);
	if (mode("push_failed"))
		return -1;
	active = id;
	return 0;
}

extern "C" int etrace_activity_pop(uint64_t id) {
	assert(observing && id == active);
	active = 0;
	return mode("pop_failed") ? -1 : 0;
}

extern "C" int etrace_activity_submission_end(uint64_t token, etrace_submission_scope* scope) {
	assert(!active && observing && token == 17);
	observing = false;
	scope->context = 45;
	scope->stream = 13;
	scope->generation = 11;
	std::memset(scope->session, 'b', 32);
	std::memset(scope->device_uuid, mode("changed_gpu") ? 'c' : 'a', 32);
	return mode("ambiguous_stream") ? 1 : 0;
}

extern "C" uint64_t pending_token() {
	return active;
}
