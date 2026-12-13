#pragma once

#include <atomic>
#include <cstdint>
#include <string>

#include "core/causality/contracts.h"

namespace etrace::agent::rdma {

struct WorkRequestKey {
	std::string device_port;
	uint32_t qp_num = 0;
	uint64_t wr_id = 0;
	uint64_t generation = 0;
};

// EventSource for RDMA/verbs work request completions and waiter resumptions (SPEC §6.2).
class VerbsRdmaSource final : public causality::IEventSource {
public:
	explicit VerbsRdmaSource(bool hooks_available = false);

	causality::CapabilitySet capabilities() const override;
	causality::Status start(const causality::SourceConfig& cfg, causality::IEventSink& sink) override;
	causality::Status reconfigure(const causality::ProbePolicy& policy) override;
	void stop() noexcept override;

	causality::Status record_event(const WorkRequestKey& wr, uint32_t tgid, uint32_t tid, uint64_t start_time_ns,
	                               causality::v1::RdmaActivity::Action action, causality::v1::Outcome outcome,
	                               uint64_t ts_ns);

private:
	bool available_;
	std::atomic<bool> running_{false};
	std::atomic<uint64_t> policy_epoch_{0};
	causality::SourceConfig cfg_;
	causality::IEventSink* sink_ = nullptr;
};

}  // namespace etrace::agent::rdma
