#include "agent/policy/node_arbiter.h"

#include <algorithm>

namespace etrace::agent::policy {

NodePolicyArbiter::NodePolicyArbiter(std::vector<uint32_t> ladder, uint32_t startup_ceiling_percent,
                                     uint32_t healthy_windows_for_recovery)
    : ladder_(std::move(ladder)),
      startup_ceiling_(startup_ceiling_percent),
      healthy_windows_required_(std::max<uint32_t>(1, healthy_windows_for_recovery)) {
	if (ladder_.empty())
		ladder_ = {1, 2, 5};
	std::ranges::sort(ladder_);
	ladder_.erase(std::ranges::unique(ladder_).begin(), ladder_.end());
	current_idx_ = ceiling_index(startup_ceiling_);
	state_.sample_percent = ladder_[current_idx_];
}

size_t NodePolicyArbiter::ceiling_index(uint32_t max_percent) const {
	size_t idx = 0;
	for (size_t i = 0; i < ladder_.size(); ++i) {
		if (ladder_[i] <= max_percent)
			idx = i;
	}
	return idx;
}

TierProposal NodePolicyArbiter::intersect_proposals(std::span<const TierProposal> proposals) {
	TierProposal strict{
	        .sample_percent = 100,
	        .max_events_per_interval = UINT32_MAX,
	        .allow_enhanced = true,
	        .allow_trace_stacks = true,
	};
	if (proposals.empty()) {
		strict.max_events_per_interval = 1500;
		strict.allow_enhanced = false;
		return strict;
	}
	for (const auto& p : proposals) {
		strict.sample_percent = std::min(strict.sample_percent, p.sample_percent);
		strict.max_events_per_interval = std::min(strict.max_events_per_interval, p.max_events_per_interval);
		strict.allow_enhanced = strict.allow_enhanced && p.allow_enhanced;
		strict.allow_trace_stacks = strict.allow_trace_stacks && p.allow_trace_stacks;
	}
	return strict;
}

ArbiterState NodePolicyArbiter::evaluate(const NodeSignals& signals, std::span<const TierProposal> proposals) {
	const auto bound = intersect_proposals(proposals);
	const size_t max_allowed_idx = ceiling_index(std::min(startup_ceiling_, bound.sample_percent));
	current_idx_ = std::min(current_idx_, max_allowed_idx);
	state_.max_events_per_interval = bound.max_events_per_interval;

	if (signals.identity_changed || signals.permit_expired_or_revoked || signals.hard_limit_exceeded) {
		healthy_streak_ = 0;
		current_idx_ = 0;
		state_.sample_percent = ladder_[0];
		state_.enhanced_enabled = false;
		state_.trace_stacks_enabled = false;
		state_.withdrawn_to_on_demand = true;
		state_.reason = "hard_protection_withdrawal";
		return state_;
	}

	const bool pressured = signals.bpf_measurement_missing || signals.counter_wrapped ||
	                       signals.budget_utilization >= kSoftWarningRatio || signals.trace_saturated;
	if (pressured) {
		healthy_streak_ = 0;
		state_.enhanced_enabled = false;
		if (signals.trace_saturated || !bound.allow_trace_stacks)
			state_.trace_stacks_enabled = false;
		if (current_idx_ > 0) {
			--current_idx_;
			state_.sample_percent = ladder_[current_idx_];
			state_.reason = "soft_pressure_step_down";
		} else {
			state_.sample_percent = ladder_[0];
			state_.withdrawn_to_on_demand = true;
			state_.reason = "minimum_tier_pressured_on_demand_only";
		}
		return state_;
	}

	if (!state_.withdrawn_to_on_demand && signals.budget_utilization <= kRecoveryRatio) {
		++healthy_streak_;
		if (healthy_streak_ >= healthy_windows_required_) {
			healthy_streak_ = 0;
			if (current_idx_ < max_allowed_idx)
				++current_idx_;
			state_.trace_stacks_enabled = bound.allow_trace_stacks;
			state_.enhanced_enabled = bound.allow_enhanced;
			state_.sample_percent = ladder_[current_idx_];
			state_.reason = "healthy_window_single_step_recovery";
			return state_;
		}
	} else {
		healthy_streak_ = 0;
	}

	state_.sample_percent = ladder_[current_idx_];
	state_.enhanced_enabled = state_.enhanced_enabled && bound.allow_enhanced;
	state_.trace_stacks_enabled = state_.trace_stacks_enabled && bound.allow_trace_stacks;
	if (state_.reason.empty()) {
		state_.enhanced_enabled = bound.allow_enhanced;
		state_.trace_stacks_enabled = bound.allow_trace_stacks;
		state_.reason = "steady";
	}
	return state_;
}

ArbiterAuditRecord NodePolicyArbiter::verify_readback(const ArbiterState& selected, const ArbiterState& readback) {
	const bool ok = selected.same_controls(readback);
	if (!ok) {
		healthy_streak_ = 0;
		state_.enhanced_enabled = false;
		state_.withdrawn_to_on_demand = true;
		state_.reason = "readback_verification_failed";
	}
	return {.selected = selected, .readback = readback, .verified = ok};
}

}  // namespace etrace::agent::policy
