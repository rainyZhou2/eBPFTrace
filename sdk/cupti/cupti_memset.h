// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cupti.h>
#include <span>

namespace etrace::sdk {

struct MemsetCallback {
	CUpti_CallbackDomain domain;
	CUpti_CallbackId id;
	bool per_thread;
	CUstream (*stream)(const void*) noexcept;
};

std::span<const MemsetCallback> memset_callbacks() noexcept;
const MemsetCallback* find_memset(CUpti_CallbackDomain domain, CUpti_CallbackId id) noexcept;

}  // namespace etrace::sdk
