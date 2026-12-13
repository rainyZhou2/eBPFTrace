#include "agent/source/synchronization/futex_lock.h"

#include <format>

namespace etrace::agent::synchronization {
namespace {

causality::v1::Identity make_thread_id(const ThreadActor& a) {
	causality::v1::Identity id;
	id.set_kind("thread");
	id.set_opaque_id(std::format("{}:{}", a.tgid, a.tid));
	id.set_generation(a.start_time_ns);
	id.set_scope(a.host_id);
	id.set_partial(a.start_time_ns == 0);
	return id;
}

causality::v1::Identity make_lock_id(const LockIdentity& l, std::string_view host_id) {
	causality::v1::Identity id;
	id.set_kind("lock");
	id.set_opaque_id(std::format("{}:{}:{}", l.shared ? "shared" : "priv", l.mm_id, l.aligned_uaddr));
	id.set_generation(l.generation);
	id.set_scope(std::string(host_id));
	id.set_partial(l.generation == 0 || l.mm_id == 0);
	return id;
}

}  // namespace

FutexLockSource::FutexLockSource(bool kernel_hooks_available) : available_(kernel_hooks_available) {}

causality::CapabilitySet FutexLockSource::capabilities() const {
	causality::CapabilitySet set;
	set.provider = "etrace-sync";
	causality::v1::SourceCapability cap;
	cap.set_name("futex_sync");
	cap.set_active(running_.load(std::memory_order_relaxed));
	cap.set_configurable(available_);
	cap.set_estimated_events_per_second(400);
	if (!available_) {
		cap.set_unavailable_reason("missing_futex_or_uprobe_hooks");
	}
	cap.add_resolves("unverified_resource_lifetime");
	cap.add_resolves("unsupported_dependency_binding");
	set.sources.push_back(std::move(cap));
	return set;
}

causality::Status FutexLockSource::start(const causality::SourceConfig& cfg, causality::IEventSink& sink) {
	if (!available_) {
		return causality::Status::Unavailable("futex/lock hooks unavailable");
	}
	cfg_ = cfg;
	sink_ = &sink;
	running_.store(true, std::memory_order_release);
	return causality::Status::Ok();
}

causality::Status FutexLockSource::reconfigure(const causality::ProbePolicy& policy) {
	policy_epoch_.store(policy.policy_epoch, std::memory_order_relaxed);
	return causality::Status::Ok();
}

void FutexLockSource::stop() noexcept {
	running_.store(false, std::memory_order_release);
	sink_ = nullptr;
}

causality::v1::Event FutexLockSource::base_event(const ThreadActor& actor, const LockIdentity& lock, uint64_t ts_ns) {
	causality::v1::Event ev;
	ev.mutable_id()->set_source_instance(std::format("{}-sync", cfg_.host_id));
	ev.set_schema_version(1);
	ev.set_host_id(cfg_.host_id);
	ev.set_job_id(cfg_.job_id);
	ev.set_provider("etrace-sync");
	ev.set_policy_epoch(policy_epoch_.load(std::memory_order_relaxed));
	ev.mutable_stamp()->set_domain("monotonic");
	ev.mutable_stamp()->set_raw_ns(ts_ns);
	*ev.mutable_actor() = make_thread_id(actor);
	*ev.add_resources() = make_lock_id(lock, cfg_.host_id);
	return ev;
}

causality::Status FutexLockSource::record_acquire(const ThreadActor& actor, const LockIdentity& lock,
                                                  const std::string& matched_op, uint64_t ts_ns,
                                                  causality::v1::Outcome outcome) {
	if (!running_.load(std::memory_order_acquire) || !sink_) {
		return causality::Status::Unavailable("futex source not running");
	}
	auto ev = base_event(actor, lock, ts_ns);
	auto* sync = ev.mutable_synchronization();
	sync->set_action(causality::v1::Synchronization::ACQUIRE);
	sync->set_outcome(outcome);
	sync->set_matched_operation(matched_op);
	return sink_->emit(std::move(ev));
}

causality::Status FutexLockSource::record_release(const ThreadActor& actor, const LockIdentity& lock,
                                                  const std::string& matched_op, uint64_t ts_ns) {
	if (!running_.load(std::memory_order_acquire) || !sink_) {
		return causality::Status::Unavailable("futex source not running");
	}
	auto ev = base_event(actor, lock, ts_ns);
	auto* sync = ev.mutable_synchronization();
	sync->set_action(causality::v1::Synchronization::RELEASE);
	sync->set_outcome(causality::v1::SATISFIED);
	sync->set_matched_operation(matched_op);
	return sink_->emit(std::move(ev));
}

causality::Status FutexLockSource::record_wait(const ThreadActor& actor, const LockIdentity& lock,
                                               const std::string& wait_id, uint64_t begin_ns, uint64_t end_ns,
                                               causality::v1::Outcome outcome) {
	if (!running_.load(std::memory_order_acquire) || !sink_) {
		return causality::Status::Unavailable("futex source not running");
	}
	auto ev = base_event(actor, lock, begin_ns);
	auto* wait = ev.mutable_wait();
	wait->set_wait_id(wait_id);
	wait->set_mode(causality::v1::ALL);
	*wait->add_prerequisites() = make_lock_id(lock, cfg_.host_id);
	wait->set_outcome(outcome);
	wait->mutable_end()->set_domain("monotonic");
	wait->mutable_end()->set_raw_ns(end_ns);
	wait->set_completion_relation(causality::v1::LOCK_RELEASE);
	return sink_->emit(std::move(ev));
}

}  // namespace etrace::agent::synchronization
