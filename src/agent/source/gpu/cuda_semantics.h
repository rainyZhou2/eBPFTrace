#pragma once

#include <atomic>
#include <cstdint>
#include <mutex>
#include <string>
#include <unordered_map>

#include "core/causality/contracts.h"

namespace etrace::agent::gpu {

enum class StreamKind : uint8_t {
	blocking = 0,
	non_blocking = 1,
	legacy_default = 2,
	ptds = 3,
};

struct StreamKey {
	uint64_t context_id = 0;
	uint64_t stream_handle = 0;
	uint64_t generation = 1;
	uint32_t thread_tid = 0;
	StreamKind kind = StreamKind::blocking;
};

struct EventRecordBinding {
	uint64_t event_handle = 0;
	uint64_t record_generation = 0;
	uint64_t stream_handle = 0;
	uint64_t stream_sequence = 0;
};

// Host-side CUDA Stream/Event/Graph semantic tracker and IEventSource (SPEC §7.2).
class CudaSemanticsSource final : public causality::IEventSource {
public:
	explicit CudaSemanticsSource(bool host_uprobes_available = false);

	causality::CapabilitySet capabilities() const override;
	causality::Status start(const causality::SourceConfig& cfg, causality::IEventSink& sink) override;
	causality::Status reconfigure(const causality::ProbePolicy& policy) override;
	void stop() noexcept override;

	causality::Status record_launch(const StreamKey& stream, uint64_t correlation_id, uint64_t begin_ns,
	                                uint64_t end_ns, uint64_t graph_launch_instance = 0);
	EventRecordBinding record_event(const StreamKey& stream, uint64_t event_handle, uint64_t ts_ns);
	causality::Status record_stream_wait_event(const StreamKey& waiter_stream, uint64_t event_handle, uint64_t ts_ns);
	causality::Status record_event_synchronize(uint32_t tgid, uint32_t tid, uint64_t event_handle, uint64_t begin_ns,
	                                           uint64_t end_ns);

	// Returns all active blocking streams in context when legacy default stream syncs.
	std::vector<uint64_t> legacy_barrier_targets(uint64_t context_id) const;

private:
	causality::v1::Identity stream_identity(const StreamKey& s) const;

	bool available_;
	std::atomic<bool> running_{false};
	std::atomic<uint64_t> policy_epoch_{0};
	causality::SourceConfig cfg_;
	causality::IEventSink* sink_ = nullptr;
	mutable std::mutex mu_;
	std::unordered_map<uint64_t, uint64_t> stream_seq_;
	std::unordered_map<uint64_t, StreamKey> known_streams_;
	std::unordered_map<uint64_t, EventRecordBinding> event_records_;
	uint64_t next_graph_instance_ = 0;
};

}  // namespace etrace::agent::gpu
