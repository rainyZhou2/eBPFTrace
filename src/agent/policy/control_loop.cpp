#include "agent/policy/control_loop.h"
#include "platform/error.h"

namespace etrace::agent::policy {

void HistoryRing::push(causality::v1::Event event) {
	std::lock_guard lock(mu_);
	if (capacity_ == 0) {
		return;
	}
	if (ring_.size() >= capacity_) {
		ring_.pop_front();
	}
	ring_.push_back(std::move(event));
}

std::vector<causality::v1::Event> HistoryRing::snapshot() const {
	std::lock_guard lock(mu_);
	return {ring_.begin(), ring_.end()};
}

size_t HistoryRing::size() const {
	std::lock_guard lock(mu_);
	return ring_.size();
}

ControlLoop::ControlLoop(CaiBudget budget, size_t history_capacity)
    : budget_(budget), cai_(budget), history_(history_capacity) {}

void ControlLoop::register_source(std::string name, causality::IEventSource* source) {
	if (source) {
		sources_[std::move(name)] = source;
	}
}

void ControlLoop::record_baseline_event(causality::v1::Event event) {
	history_.push(std::move(event));
}

void ControlLoop::push_policy(const CaiAction& action, std::chrono::steady_clock::time_point now, uint32_t ttl) {
	if (!action.probes_changed) {
		return;
	}
	causality::ProbePolicy policy;
	policy.policy_epoch = ++policy_epoch_;
	policy.enabled_sources = action.active_sources;
	policy.max_events_per_second = budget_.max_events_per_second;
	policy.ttl_seconds = std::min(
	        ttl, static_cast<uint32_t>(std::chrono::duration_cast<std::chrono::seconds>(budget_.max_ttl).count()));
	auto apply = [&](causality::IEventSource& source) {
		try {
			return source.reconfigure(policy);
		} catch (const std::exception& e) {
			return causality::Status::Unavailable(e.what());
		} catch (...) {
			return causality::Status::Unavailable("invalid source failure");
		}
	};
	if (sources_.empty())
		throw Error("probe controller has no source");
	for (auto& [_, src] : sources_) {
		auto status = apply(*src);
		if (status.ok())
			continue;
		// A failed reply can follow a successful attach. Fence every source, including the failed one.
		policy.enabled_sources.clear();
		policy.ttl_seconds = 0;
		bool restored = true;
		for (auto& [name, source] : sources_) {
			bool ok = false;
			for (int attempt = 0; attempt < 2 && !ok; ++attempt) {
				policy.policy_epoch = ++policy_epoch_;
				ok = apply(*source).ok();
			}
			restored &= ok;
		}
		cai_.tick(now, {.kill_switch = true});
		if (!restored)
			blocked_until_ = std::chrono::steady_clock::now() + budget_.max_ttl;
		throw Error(std::string(restored ? "probe change failed, baseline restored: "
		                                 : "probe rollback unconfirmed: ") +
		            status.message);
	}
}

CaiAction ControlLoop::apply_plan(std::chrono::steady_clock::time_point now, const causality::v1::ProbePlan& plan,
                                  const CaiTelemetry& telemetry) {
	auto next = cai_;
	auto action = next.trigger(now, plan, telemetry);
	push_policy(action, now, plan.ttl_seconds());
	cai_ = std::move(next);
	return action;
}

CaiAction ControlLoop::step(std::chrono::steady_clock::time_point now, const CaiTelemetry& telemetry) {
	if (now < blocked_until_)
		return {.state = CaiState::degraded};
	auto next = cai_;
	auto action = next.tick(now, telemetry);
	push_policy(action, now);
	cai_ = std::move(next);
	return action;
}

CaiAction ControlLoop::kill(std::chrono::steady_clock::time_point now) {
	auto next = cai_;
	auto action = next.cancel(now);
	push_policy(action, now);
	cai_ = std::move(next);
	return action;
}

}  // namespace etrace::agent::policy
