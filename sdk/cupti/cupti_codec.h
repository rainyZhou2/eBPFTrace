#pragma once
#include <cupti.h>
#include <optional>
#include <unordered_map>

#include "publisher.h"

namespace etrace::sdk {
#if CUDA_VERSION >= 13000
using KernelActivity = CUpti_ActivityKernel10;
#else
using KernelActivity = CUpti_ActivityKernel9;
#endif
struct ActivityRecord {
	CUpti_ActivityKind kind{};
	uint64_t start = 0, end = 0, external = 0, event_sync_id = 0;
	uint32_t correlation = 0, context = 0, stream = 0, device = 0, graph = 0, event = 0;
	uint32_t tid = 0, pid = 0, status = 0;
	CUpti_ActivitySynchronizationType sync{};
	const char* uvm_kind = nullptr;
	CUuuid uuid{};
};

std::optional<ActivityRecord> decode(const void* source) noexcept;
class CuptiCodec {
public:
	void operator()(Publisher& destination, const ActivityRecord& record);

private:
	std::unordered_map<uint32_t, uint64_t> correlations_;
	std::unordered_map<uint32_t, std::string> devices_;
};
}  // namespace etrace::sdk
