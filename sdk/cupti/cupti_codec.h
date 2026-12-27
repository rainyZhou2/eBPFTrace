#pragma once
#include <cupti.h>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "publisher.h"

namespace etrace::sdk {
#if CUDA_VERSION >= 13000
using KernelActivity = CUpti_ActivityKernel10;
#else
using KernelActivity = CUpti_ActivityKernel9;
#endif
struct ActivityRecord {
	CUpti_ActivityKind kind{};
	uint64_t start = 0, end = 0, external = 0, event_sync_id = 0, stream_generation = 0;
	uint32_t correlation = 0, context = 0, stream = 0, device = 0, graph = 0, event = 0;
	uint32_t tid = 0, pid = 0, status = 0, cbid = 0;
	CUpti_ActivitySynchronizationType sync{};
	const char* uvm_kind = nullptr;
	bool stream_destroyed = false;
	bool is_nccl_external = false;
	CUuuid uuid{};
};

// Thread-safe host-side CUDA stream enqueue tracker populated by synchronous
// CUPTI API callbacks and consumed by CuptiCodec on the async worker thread.
class StreamOrderTracker {
public:
	static constexpr size_t kMaxStreams = 16384;
	static constexpr size_t kMaxCorrelations = 65536;

	struct ResolvedOrder {
		uint64_t generation = 1;
		std::optional<uint64_t> sequence;
		bool prev_synced = false;
	};
	struct ResolvedMarker {
		uint64_t generation = 1;
		std::optional<uint64_t> prefix;
		bool prev_synced = false;
	};

	void on_capture_begin(uint32_t context, uint32_t stream) noexcept;
	void on_capture_end(uint32_t context, uint32_t stream) noexcept;
	void on_stream_sync(uint32_t context, uint32_t stream) noexcept;
	void on_context_sync(uint32_t context) noexcept;
	uint64_t on_stream_destroy(uint32_t context, uint32_t stream) noexcept;
	void on_enqueue_enter(uint32_t correlation, uint32_t context, uint32_t stream, bool is_graph) noexcept;
	void on_enqueue_exit(uint32_t correlation, bool succeeded, uint32_t context, uint32_t stream,
	                     bool is_graph) noexcept;
	void on_marker_enter(uint32_t correlation, uint32_t context, uint32_t stream) noexcept;
	void on_marker_exit(uint32_t correlation, bool succeeded, uint32_t context, uint32_t stream) noexcept;
	bool has_correlation(uint32_t correlation) const noexcept;
	ResolvedOrder consume(uint32_t correlation, uint32_t context, uint32_t stream, bool is_graph_activity,
	                      uint32_t node_graph_id) noexcept;
	ResolvedMarker resolve_marker(uint32_t correlation, uint32_t context, uint32_t stream) const noexcept;
	void register_nccl_scope(uint64_t scope_id, const uint64_t* tokens, size_t count) noexcept;
	std::vector<uint64_t> nccl_tokens(uint64_t scope_id) const noexcept;

private:
	using StreamKey = std::pair<uint32_t, uint32_t>;
	struct StreamState {
		uint64_t generation = 1;
		uint64_t sequence = 0;
		uint64_t synced_sequence = 0;
		bool capturing = false;
		bool poisoned = false;
	};
	struct Ticket {
		uint32_t context = 0;
		uint32_t stream = 0;
		uint64_t generation = 1;
		uint64_t sequence = 0;
		bool is_graph = false;
		bool prev_synced = false;
		bool consumed = false;
		bool aborted = false;
	};
	struct MarkerTicket {
		uint32_t context = 0;
		uint32_t stream = 0;
		uint64_t generation = 1;
		uint64_t prefix = 0;
		bool prev_synced = false;
	};

	StreamState* ensure_stream_locked(uint32_t context, uint32_t stream) noexcept;
	void record_enter_locked(uint32_t correlation, uint32_t context, uint32_t stream, bool is_graph) noexcept;
	void record_marker_locked(uint32_t correlation, uint32_t context, uint32_t stream) noexcept;

	mutable std::mutex mu_;
	std::map<StreamKey, StreamState> streams_;
	std::unordered_map<uint32_t, Ticket> tickets_;
	std::deque<uint32_t> order_;
	std::unordered_map<uint32_t, MarkerTicket> markers_;
	std::deque<uint32_t> marker_order_;
	std::unordered_map<uint64_t, std::vector<uint64_t>> nccl_scopes_;
	std::deque<uint64_t> nccl_scope_order_;
};

std::optional<ActivityRecord> decode(const void* source) noexcept;
class CuptiCodec {
public:
	explicit CuptiCodec(std::shared_ptr<StreamOrderTracker> tracker = nullptr) : tracker_(std::move(tracker)) {}
	void operator()(Publisher& destination, const ActivityRecord& record);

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

	std::shared_ptr<StreamOrderTracker> tracker_;
	std::unordered_map<uint32_t, uint64_t> correlations_;
	std::unordered_map<uint32_t, uint64_t> nccl_correlations_;
	std::unordered_set<uint64_t> emitted_nccl_tokens_;
	std::deque<uint64_t> emitted_nccl_ring_;
	std::unordered_map<uint32_t, std::string> devices_;
	std::unordered_map<uint32_t, uint64_t> api_starts_;
	std::deque<uint32_t> api_ring_;
	std::map<StreamGenKey, CompletedCommand> completed_;
	std::map<StreamSeqKey, uint64_t> seq_end_times_;
	std::deque<StreamSeqKey> seq_end_ring_;
	std::multimap<StreamSeqKey, DeferredCudaEvent> deferred_events_;
};
}  // namespace etrace::sdk
