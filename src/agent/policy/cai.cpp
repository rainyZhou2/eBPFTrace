#include "agent/policy/cai.h"

#include <algorithm>

namespace etrace::agent::policy {

const char* to_string(CaiState s) {
	switch (s) {
		case CaiState::baseline:
			return "BASELINE";
		case CaiState::triggered:
			return "TRIGGERED";
		case CaiState::targeted:
			return "TARGETED";
		case CaiState::cooldown:
			return "COOLDOWN";
		case CaiState::degraded:
			return "DEGRADED";
	}
	return "UNKNOWN";
}

CaiController::CaiController(CaiBudget budget) : budget_(budget) {}

bool CaiController::within_budget(std::chrono::steady_clock::time_point now, const CaiTelemetry& telemetry) {
	constexpr double high_water = .8, low_water = .6;
	constexpr auto sustained = 10s;
	if (telemetry.queue_saturation > high_water) {
		if (!high_since_)
			high_since_ = now;
		if (now - *high_since_ >= sustained)
			queue_limited_ = true;
	} else {
		high_since_.reset();
	}
	if (telemetry.queue_saturation > telemetry.max_queue_saturation)
		queue_limited_ = true;
	const bool healthy = telemetry.healthy() && (state_ != CaiState::targeted || telemetry.allows_expansion());
	if (!queue_limited_)
		return healthy;
	if (!healthy || telemetry.queue_saturation >= low_water) {
		drained_since_.reset();
		return false;
	}
	if (!drained_since_)
		drained_since_ = now;
	if (now - *drained_since_ < budget_.cooldown)
		return false;
	state_entered_ = *drained_since_;
	drained_since_.reset();
	queue_limited_ = false;
	return true;
}

CaiAction CaiController::enter_degraded(std::chrono::steady_clock::time_point now) {
	const bool changed = !active_sources_.empty();
	active_sources_.clear();
	state_ = CaiState::degraded;
	state_entered_ = now;
	ttl_deadline_ = {};
	return {.state = state_, .active_sources = active_sources_, .probes_changed = changed};
}

CaiAction CaiController::enter_cooldown(std::chrono::steady_clock::time_point now) {
	const bool changed = !active_sources_.empty();
	active_sources_.clear();
	state_ = CaiState::cooldown;
	state_entered_ = now;
	ttl_deadline_ = {};
	return {.state = state_, .active_sources = active_sources_, .probes_changed = changed};
}

CaiAction CaiController::trigger(std::chrono::steady_clock::time_point now, const causality::v1::ProbePlan& plan,
                                 const CaiTelemetry& telemetry) {
	if (!within_budget(now, telemetry)) {
		return enter_degraded(now);
	}
	if (state_ == CaiState::targeted && now >= ttl_deadline_)
		return enter_cooldown(now);
	if (state_ == CaiState::cooldown || state_ == CaiState::degraded ||
	    (state_ == CaiState::targeted && now - state_entered_ < budget_.min_dwell)) {
		return {.state = state_, .active_sources = active_sources_, .probes_changed = false};
	}
	if (!telemetry.allows_expansion() || plan.sources().empty() || plan.ttl_seconds() == 0 ||
	    plan.estimated_events_per_second() > budget_.max_events_per_second ||
	    static_cast<uint32_t>(plan.sources_size()) > budget_.max_active_sources) {
		return {.state = state_, .active_sources = active_sources_, .probes_changed = false};
	}

	const auto ttl = std::min(Duration{std::chrono::seconds(plan.ttl_seconds())}, budget_.max_ttl);
	state_ = CaiState::triggered;
	state_entered_ = now;
	ttl_deadline_ = now + ttl;
	std::vector<std::string> next(plan.sources().begin(), plan.sources().end());
	const bool changed = next != active_sources_;
	active_sources_ = std::move(next);
	state_ = CaiState::targeted;
	return {.state = state_, .active_sources = active_sources_, .probes_changed = changed};
}

CaiAction CaiController::tick(std::chrono::steady_clock::time_point now, const CaiTelemetry& telemetry) {
	if (!within_budget(now, telemetry)) {
		return enter_degraded(now);
	}
	switch (state_) {
		case CaiState::baseline:
			return {.state = state_, .active_sources = active_sources_, .probes_changed = false};
		case CaiState::triggered:
		case CaiState::targeted:
			if (now >= ttl_deadline_) {
				return enter_cooldown(now);
			}
			return {.state = state_, .active_sources = active_sources_, .probes_changed = false};
		case CaiState::cooldown:
		case CaiState::degraded:
			if (now - state_entered_ >= budget_.cooldown) {
				state_ = CaiState::baseline;
				state_entered_ = now;
			}
			return {.state = state_, .active_sources = active_sources_, .probes_changed = false};
	}
	return {.state = state_, .active_sources = active_sources_, .probes_changed = false};
}

CaiAction CaiController::cancel(std::chrono::steady_clock::time_point now) {
	if (state_ == CaiState::baseline || state_ == CaiState::degraded) {
		const bool changed = !active_sources_.empty();
		active_sources_.clear();
		return {.state = state_, .active_sources = active_sources_, .probes_changed = changed};
	}
	return enter_cooldown(now);
}

}  // namespace etrace::agent::policy
