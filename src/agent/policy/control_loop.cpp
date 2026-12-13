#include "agent/policy/control_loop.h"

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
    : cai_(budget), history_(history_capacity) {}

void ControlLoop::register_source(std::string name, causality::IEventSource* source) {
	if (source) {
		sources_[std::move(name)] = source;
	}
}

void ControlLoop::record_baseline_event(causality::v1::Event event) {
	history_.push(std::move(event));
}

void ControlLoop::push_policy(const CaiAction& action) {
	if (!action.probes_changed) {
		return;
	}
	causality::ProbePolicy policy;
	policy.policy_epoch = ++policy_epoch_;
	policy.enabled_sources = action.active_sources;
	for (auto& [_, src] : sources_) {
		(void)src->reconfigure(policy);
	}
}

CaiAction ControlLoop::apply_plan(std::chrono::steady_clock::time_point now, const causality::v1::ProbePlan& plan,
                                  const CaiTelemetry& telemetry) {
	auto action = cai_.trigger(now, plan, telemetry);
	push_policy(action);
	return action;
}

CaiAction ControlLoop::step(std::chrono::steady_clock::time_point now, const CaiTelemetry& telemetry) {
	auto action = cai_.tick(now, telemetry);
	push_policy(action);
	return action;
}

CaiAction ControlLoop::kill(std::chrono::steady_clock::time_point now) {
	auto action = cai_.cancel(now);
	push_policy(action);
	return action;
}

}  // namespace etrace::agent::policy
