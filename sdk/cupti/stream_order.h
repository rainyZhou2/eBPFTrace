#pragma once
#include <atomic>
#include <cstdint>
#include <deque>
#include <map>
#include <mutex>
#include <optional>
#include <thread>
#include <unordered_map>
#include <vector>

namespace etrace::sdk {
// CUPTI gives one 64-bit word per API invocation, shared only by its entry and exit.
// Zero denotes no valid observation; a real stream ID of zero must round-trip.
[[nodiscard]] constexpr uint64_t stream_cookie(uint32_t context, uint32_t stream) noexcept {
	return context && stream != UINT32_MAX ? (uint64_t{context} << 32) | (uint64_t{stream} + 1) : 0;
}

[[nodiscard]] constexpr uint32_t entry_stream(uint32_t context, uint64_t cookie) noexcept {
	return context && (cookie >> 32) == context ? static_cast<uint32_t>(cookie) - 1 : UINT32_MAX;
}

// Thread-safe host-side CUDA stream enqueue tracker populated by synchronous
// CUPTI API callbacks and consumed by CuptiCodec on the async worker thread.
class StreamOrderTracker {
public:
	static constexpr size_t kMaxStreams = 16384;
	static constexpr size_t kMaxCorrelations = 65536;
	static constexpr size_t kMaxPendingSyncs = 4096;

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
	struct SubmissionScope {
		uint32_t context = 0, stream = 0;
		uint64_t generation = 0;
		bool operator==(const SubmissionScope&) const = default;
	};

	StreamOrderTracker();
	uint64_t begin_observation() noexcept;
	void retire_observations() noexcept;
	std::optional<SubmissionScope> end_observation(uint64_t token) noexcept;

	void on_capture_begin(uint32_t context, uint32_t stream) noexcept;
	void on_capture_end(uint32_t context, uint32_t stream) noexcept;
	uint64_t begin_sync(uint32_t context, std::optional<uint32_t> stream = {}) noexcept;
	void finish_sync(uint64_t ticket, bool succeeded, uint32_t context,
	                 std::optional<uint32_t> stream = {}) noexcept;
	uint64_t take_lost() noexcept { return lost_.exchange(0); }
	uint64_t pending_syncs() const noexcept;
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
		uint64_t last_commit = 0;
		uint64_t committed_sequence = 0;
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
		bool committed = false;
	};
	struct SyncTicket {
		uint32_t context;
		std::optional<uint32_t> stream;
	};
	struct Observation {
		uint64_t token;
		SubmissionScope scope{};
		bool ambiguous = false;
	};
	struct MarkerTicket {
		uint32_t context = 0;
		uint32_t stream = 0;
		uint64_t generation = 1;
		uint64_t prefix = 0;
		bool prev_synced = false;
		bool committed = false;
		bool aborted = false;
	};

	StreamState* ensure_stream_locked(uint32_t context, uint32_t stream) noexcept;
	void record_enter_locked(uint32_t correlation, uint32_t context, uint32_t stream, bool is_graph) noexcept;
	void record_marker_locked(uint32_t correlation, uint32_t context, uint32_t stream) noexcept;

	mutable std::mutex mu_;
	mutable std::atomic<uint64_t> lost_{0};
	uint64_t serial_ = 0;
	std::unordered_map<uint64_t, SyncTicket> pending_;
	std::map<std::thread::id, std::vector<Observation>> observations_;
	bool observations_closed_ = false;
	std::map<StreamKey, StreamState> streams_;
	std::unordered_map<uint32_t, Ticket> tickets_;
	std::deque<uint32_t> order_;
	std::unordered_map<uint32_t, MarkerTicket> markers_;
	std::deque<uint32_t> marker_order_;
	std::unordered_map<uint64_t, std::vector<uint64_t>> nccl_scopes_;
	std::deque<uint64_t> nccl_scope_order_;
};

}  // namespace etrace::sdk
