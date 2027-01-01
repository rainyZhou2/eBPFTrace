#pragma once
#include <cupti.h>
#include <deque>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "cupti_coverage.h"
#include "publisher.h"
#include "stream_order.h"

namespace etrace::sdk {
#if CUDA_VERSION >= 13000
using KernelActivity = CUpti_ActivityKernel10;
#else
using KernelActivity = CUpti_ActivityKernel9;
#endif
struct ActivityRecord {
	CUpti_ActivityKind kind{};
	uint64_t start = 0, end = 0, external = 0, event_sync_id = 0, stream_generation = 0;
	uint64_t copy_bytes = 0;
	uint32_t copy_src = 0, copy_dst = 0;
	uint8_t copy_kind = 0;
	uint32_t correlation = 0, context = 0, stream = 0, device = 0, graph = 0, event = 0;
	uint32_t tid = 0, pid = 0, status = 0, cbid = 0;
	CUpti_ActivitySynchronizationType sync{};
	const char* uvm_kind = nullptr;
	bool stream_destroyed = false;
	bool is_nccl_external = false;
	bool coverage_opened = false, progress = false;
	CUuuid uuid{}, physical_uuid{};
};

bool ends_context_generation(CUpti_ActivityKind kind, uint32_t cbid) noexcept;
std::optional<ActivityRecord> decode(const void* source) noexcept;
enum class CuptiMode { full, timing_v1 };
class CuptiCodec {
public:
	explicit CuptiCodec(std::shared_ptr<StreamOrderTracker> tracker = nullptr, CuptiMode mode = CuptiMode::full);
	void operator()(Publisher& destination, const ActivityRecord& record);
	bool heartbeats() const { return coverage_.enabled(); }
	void heartbeat(Publisher& out, uint64_t lost);
	void finish(Publisher& out, uint64_t lost);

private:
	struct CompletedCommand {
		uint64_t sequence = 0;
		uint64_t end_ns = 0;
	};
	using StreamGenKey = std::tuple<uint32_t, uint32_t, uint64_t>;
	using StreamSeqKey = std::tuple<uint32_t, uint32_t, uint64_t, uint64_t>;
	struct DeferredCudaEvent {
		ActivityRecord record;
		StreamOrderTracker::ResolvedMarker marker;
	};

	void emit_cuda_event(Publisher& destination, const ActivityRecord& record,
	                     const StreamOrderTracker::ResolvedMarker& marker);

	CuptiMode mode_;
	std::shared_ptr<StreamOrderTracker> tracker_;
	std::unordered_map<uint32_t, uint64_t> correlations_;
	std::unordered_map<uint32_t, uint64_t> nccl_correlations_;
	std::unordered_set<uint64_t> emitted_nccl_tokens_;
	std::deque<uint64_t> emitted_nccl_ring_;
	CuptiCoverage coverage_;
	bool generation_lost_ = false;
	std::unordered_map<uint32_t, uint64_t> api_starts_;
	std::deque<uint32_t> api_ring_;
	std::map<StreamGenKey, CompletedCommand> completed_;
	std::map<StreamSeqKey, uint64_t> seq_end_times_;
	std::deque<StreamSeqKey> seq_end_ring_;
	std::multimap<StreamSeqKey, DeferredCudaEvent> deferred_events_;
};
}  // namespace etrace::sdk
