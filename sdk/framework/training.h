// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <cstddef>
#include <cstdint>

// The binding owns an opaque stream until close, serializes lifetime operations
// and never invokes a stream inherited across fork.
extern "C" {
void* etrace_training_open_v1(const char* config, size_t length) noexcept;
int etrace_training_push_v2(void* handle, uint64_t step, uint64_t begin, uint64_t end, int completed_step) noexcept;
int etrace_training_close_v1(void* handle, unsigned timeout_ms, uint64_t* counters) noexcept;
}
