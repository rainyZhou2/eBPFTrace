#pragma once

#include <atomic>
#include <cstdint>
#include <mutex>
#include <string>

#include "agent/source/scheduler/state_machine.h"
#include "core/causality/contracts.h"

namespace etrace::agent::scheduler {

struct CgroupQuotaSnapshot {
	uint64_t cgroup_id = 0;
	uint64_t nr_throttled = 0;
	uint64_t throttled_usec = 0;
	bool cfs_throttled_active = false;
};

// EventSource bridging scheduler::StateMachine and cgroup v2 CPU quota
// throttling into typed causality::v1::Event facts (SPEC §6.1).
class QuotaSchedulerSource final : public causality::IEventSource {
public:
	QuotaSchedulerSource(bool sched_available, bool quota_hooks_available);

	causality::CapabilitySet capabilities() const override;
	causality::Status start(const causality::SourceConfig& cfg, causality::IEventSink& sink) override;
	causality::Status reconfigure(const causality::ProbePolicy& policy) override;
	void stop() noexcept override;

	causality::Status on_switch_in(const ThreadKey& k, uint64_t ts_ns, uint32_t cpu,
	                               const std::string& runnable_id = {});
	causality::Status on_switch_out(const ThreadKey& k, uint64_t ts_ns, bool runnable, uint32_t cpu,
	                                const std::string& wait_or_runnable_id = {});
	causality::Status on_wakeup(const ThreadKey& k, uint64_t ts_ns, const std::string& wait_id = {});
	causality::Status on_cgroup_throttle(const ThreadKey& k, const CgroupQuotaSnapshot& quota, uint64_t begin_ns,
	                                     uint64_t end_ns);

private:
	causality::Status emit_transition(const TransitionRecord& rec, const std::string& reason,
	                                  const std::string& wait_id, const std::string& runnable_id);

	bool sched_available_;
	bool quota_available_;
	std::atomic<bool> running_{false};
	std::atomic<uint64_t> policy_epoch_{0};
	causality::SourceConfig cfg_;
	causality::IEventSink* sink_ = nullptr;
	std::mutex mu_;
	StateMachine sm_;
};

}  // namespace etrace::agent::scheduler
