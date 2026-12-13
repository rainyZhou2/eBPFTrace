#pragma once

#include <atomic>
#include <cstdint>
#include <string>

#include "core/causality/contracts.h"

namespace etrace::agent::synchronization {

struct LockIdentity {
	uint64_t mm_id = 0;
	uint64_t aligned_uaddr = 0;
	uint64_t generation = 0;
	bool shared = false;
};

struct ThreadActor {
	std::string host_id;
	uint32_t tgid = 0;
	uint32_t tid = 0;
	uint64_t start_time_ns = 0;
};

// EventSource for Futex/Mutex/RWLock acquire, release, and wait predicates (SPEC §6.2).
class FutexLockSource final : public causality::IEventSource {
public:
	explicit FutexLockSource(bool kernel_hooks_available = false);

	causality::CapabilitySet capabilities() const override;
	causality::Status start(const causality::SourceConfig& cfg, causality::IEventSink& sink) override;
	causality::Status reconfigure(const causality::ProbePolicy& policy) override;
	void stop() noexcept override;

	causality::Status record_acquire(const ThreadActor& actor, const LockIdentity& lock,
	                                 const std::string& matched_op, uint64_t ts_ns,
	                                 causality::v1::Outcome outcome = causality::v1::SATISFIED);
	causality::Status record_release(const ThreadActor& actor, const LockIdentity& lock,
	                                 const std::string& matched_op, uint64_t ts_ns);
	causality::Status record_wait(const ThreadActor& actor, const LockIdentity& lock, const std::string& wait_id,
	                              uint64_t begin_ns, uint64_t end_ns, causality::v1::Outcome outcome);

private:
	causality::v1::Event base_event(const ThreadActor& actor, const LockIdentity& lock, uint64_t ts_ns);

	bool available_;
	std::atomic<bool> running_{false};
	std::atomic<uint64_t> policy_epoch_{0};
	causality::SourceConfig cfg_;
	causality::IEventSink* sink_ = nullptr;
};

}  // namespace etrace::agent::synchronization
