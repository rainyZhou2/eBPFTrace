#pragma once

#include <atomic>
#include <cstdint>
#include <string>

#include "core/causality/contracts.h"

namespace etrace::agent::memory {

enum class VmEventKind : uint8_t {
	page_fault_major = 1,
	page_fault_minor = 2,
	direct_reclaim = 3,
	compaction = 4,
};

// EventSource for Linux page faults, direct reclaim, and compaction (SPEC §6.2).
class VmReclaimSource final : public causality::IEventSource {
public:
	explicit VmReclaimSource(bool hooks_available = false);

	causality::CapabilitySet capabilities() const override;
	causality::Status start(const causality::SourceConfig& cfg, causality::IEventSink& sink) override;
	causality::Status reconfigure(const causality::ProbePolicy& policy) override;
	void stop() noexcept override;

	causality::Status record_interval(uint32_t tgid, uint32_t tid, uint64_t start_time_ns, uint64_t cgroup_id,
	                                  VmEventKind kind, uint64_t begin_ns, uint64_t end_ns);

private:
	bool available_;
	std::atomic<bool> running_{false};
	std::atomic<uint64_t> policy_epoch_{0};
	causality::SourceConfig cfg_;
	causality::IEventSink* sink_ = nullptr;
};

}  // namespace etrace::agent::memory
