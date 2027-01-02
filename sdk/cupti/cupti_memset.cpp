// SPDX-License-Identifier: Apache-2.0
#include "cupti_memset.h"

namespace etrace::sdk {
namespace {

CUstream default_stream(const void*) noexcept {
	return nullptr;
}

template <typename Params>
CUstream driver_stream(const void* args) noexcept {
	return static_cast<const Params*>(args)->hStream;
}

template <typename Params>
CUstream runtime_stream(const void* args) noexcept {
	return static_cast<const Params*>(args)->stream;
}

constexpr auto driver = CUPTI_CB_DOMAIN_DRIVER_API;
constexpr auto runtime = CUPTI_CB_DOMAIN_RUNTIME_API;
constexpr MemsetCallback callbacks[] = {
        {runtime, CUPTI_RUNTIME_TRACE_CBID_cudaMemset_v3020, false, default_stream},
        {runtime, CUPTI_RUNTIME_TRACE_CBID_cudaMemset_ptds_v7000, true, default_stream},
        {runtime, CUPTI_RUNTIME_TRACE_CBID_cudaMemsetAsync_v3020, false, runtime_stream<cudaMemsetAsync_v3020_params>},
        {runtime, CUPTI_RUNTIME_TRACE_CBID_cudaMemsetAsync_ptsz_v7000, true,
         runtime_stream<cudaMemsetAsync_ptsz_v7000_params>},
        {driver, CUPTI_DRIVER_TRACE_CBID_cuMemsetD8_v2, false, default_stream},
        {driver, CUPTI_DRIVER_TRACE_CBID_cuMemsetD8_v2_ptds, true, default_stream},
        {driver, CUPTI_DRIVER_TRACE_CBID_cuMemsetD8Async, false, driver_stream<cuMemsetD8Async_params>},
        {driver, CUPTI_DRIVER_TRACE_CBID_cuMemsetD8Async_ptsz, true, driver_stream<cuMemsetD8Async_ptsz_params>},
        {driver, CUPTI_DRIVER_TRACE_CBID_cuMemsetD16_v2, false, default_stream},
        {driver, CUPTI_DRIVER_TRACE_CBID_cuMemsetD16_v2_ptds, true, default_stream},
        {driver, CUPTI_DRIVER_TRACE_CBID_cuMemsetD16Async, false, driver_stream<cuMemsetD16Async_params>},
        {driver, CUPTI_DRIVER_TRACE_CBID_cuMemsetD16Async_ptsz, true, driver_stream<cuMemsetD16Async_ptsz_params>},
        {driver, CUPTI_DRIVER_TRACE_CBID_cuMemsetD32_v2, false, default_stream},
        {driver, CUPTI_DRIVER_TRACE_CBID_cuMemsetD32_v2_ptds, true, default_stream},
        {driver, CUPTI_DRIVER_TRACE_CBID_cuMemsetD32Async, false, driver_stream<cuMemsetD32Async_params>},
        {driver, CUPTI_DRIVER_TRACE_CBID_cuMemsetD32Async_ptsz, true, driver_stream<cuMemsetD32Async_ptsz_params>},
};
}  // namespace

std::span<const MemsetCallback> memset_callbacks() noexcept {
	return callbacks;
}

const MemsetCallback* find_memset(CUpti_CallbackDomain domain, CUpti_CallbackId id) noexcept {
	for (const auto& cb : callbacks)
		if (cb.domain == domain && cb.id == id)
			return &cb;
	return nullptr;
}

}  // namespace etrace::sdk
