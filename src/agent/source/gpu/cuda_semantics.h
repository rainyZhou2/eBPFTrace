#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <map>
#include <mutex>
#include <string>
#include <tuple>
#include <vector>

#include "core/causality/contracts.h"

namespace etrace::agent::gpu {

enum class StreamKind : uint8_t {
	blocking = 0,
	non_blocking = 1,
	legacy_default = 2,
	ptds = 3,
};

// context_id is an adapter cookie for one process and device partition, never a CUDA ordinal.
struct StreamKey {
	uint64_t context_id = 0;
	uint64_t stream_handle = 0;
	uint64_t generation = 1;
	uint32_t thread_tid = 0;
	StreamKind kind = StreamKind::blocking;
	uint64_t context_generation = 1;
	uint64_t thread_start_ns = 0;
};

struct EventRecordBinding {
	uint64_t event_handle = 0;
	uint64_t record_generation = 0;
	uint64_t stream_handle = 0;
	uint64_t stream_sequence = 0;
	uint64_t context_id = 0;
	uint64_t recorded_ns = 0;
	uint64_t token = 0;
	causality::Status status;
};

// Host-side CUDA Stream/Event/Graph semantic tracker and IEventSource (SPEC §7.2).
class CudaSemanticsSource final : public causality::IEventSource {
public:
	explicit CudaSemanticsSource(bool host_uprobes_available = false);

	causality::CapabilitySet capabilities() const override;
	causality::Status start(const causality::SourceConfig& cfg, causality::IEventSink& sink) override;
	causality::Status reconfigure(const causality::ProbePolicy& policy) override;
	void stop() noexcept override;

	causality::Status destroy_context(const StreamKey& stream, uint64_t ts_ns);
	causality::Status destroy_event(const StreamKey& stream, uint64_t event_handle, uint64_t ts_ns);
	causality::Status destroy_stream(const StreamKey& stream, uint64_t ts_ns);
	causality::Status record_launch(const StreamKey& stream, uint64_t correlation_id, uint64_t begin_ns,
	                                uint64_t end_ns, uint64_t graph_launch_instance = 0);
	EventRecordBinding record_event(const StreamKey& stream, uint64_t event_handle, uint64_t ts_ns,
	                                uint64_t completion_ns = 0);
	causality::Status record_stream_wait_event(const StreamKey& waiter_stream, uint64_t event_handle,
	                                           uint64_t ts_ns);
	causality::Status record_event_synchronize(uint32_t tgid, uint32_t tid, uint64_t event_handle,
	                                           uint64_t begin_ns, uint64_t end_ns, uint64_t context_id = 0,
	                                           uint64_t thread_start_ns = 0, uint64_t context_generation = 1);

	// Returns all active blocking streams in context when legacy default stream syncs.
	std::vector<uint64_t> legacy_barrier_targets(uint64_t context_id) const;

private:
	using StreamSlot = std::tuple<uint64_t, uint64_t, uint32_t>;
	struct ContextState {
		uint64_t generation;
		bool active;
	};
	struct StreamState {
		StreamKey key;
		uint64_t token;
		uint64_t sequence;
		bool active = true;
	};
	void retire_context(uint64_t context);
	causality::Status publish_gap(std::unique_lock<std::mutex>& lock, uint64_t ts, const char* reason);
	causality::Status track_stream(const StreamKey&, StreamState*&);
	causality::v1::Identity stream_identity(const StreamState&) const;
	causality::v1::Identity event_identity(const EventRecordBinding&) const;
	EventRecordBinding visible_record(uint64_t context, uint64_t handle, uint64_t at) const;
	causality::v1::Event base_event(uint64_t ts) const;
	causality::Status publish(std::unique_lock<std::mutex>& lock, causality::v1::Event event);

	bool available_;
	std::atomic<bool> running_{false};
	std::atomic<uint64_t> policy_epoch_{0};
	causality::SourceConfig cfg_;
	causality::IEventSink* sink_ = nullptr;
	mutable std::mutex mu_;
	std::condition_variable idle_;
	size_t inflight_ = 0;
	std::string instance_;
	uint64_t token_ = 0;
	std::map<uint64_t, ContextState> contexts_;
	std::map<StreamSlot, StreamState> streams_;
	std::map<std::pair<uint64_t, uint64_t>, std::deque<EventRecordBinding>> records_;
};
}  // namespace etrace::agent::gpu
