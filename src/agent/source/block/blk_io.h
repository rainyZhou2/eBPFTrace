#pragma once

#include <atomic>
#include <cstdint>
#include <string>

#include "core/causality/contracts.h"

namespace etrace::agent::block {

struct BlockRequestKey {
	std::string queue_or_device;
	uint64_t request_token = 0;
	uint64_t generation = 0;
};

// EventSource for block I/O issue/completion with explicit device-level
// vs thread-level attribution boundaries (SPEC §6.2).
class BlockIoSource final : public causality::IEventSource {
public:
	explicit BlockIoSource(bool hooks_available = false);

	causality::CapabilitySet capabilities() const override;
	causality::Status start(const causality::SourceConfig& cfg, causality::IEventSink& sink) override;
	causality::Status reconfigure(const causality::ProbePolicy& policy) override;
	void stop() noexcept override;

	causality::Status record_io(const BlockRequestKey& req, uint32_t tgid, uint32_t tid, uint64_t start_time_ns,
	                            uint64_t issue_ns, uint64_t complete_ns, bool partial_completion = false);

private:
	bool available_;
	std::atomic<bool> running_{false};
	std::atomic<uint64_t> policy_epoch_{0};
	causality::SourceConfig cfg_;
	causality::IEventSink* sink_ = nullptr;
};

}  // namespace etrace::agent::block
