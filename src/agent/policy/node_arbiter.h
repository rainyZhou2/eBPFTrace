#pragma once

#include <cstdint>
#include <span>
#include <string>
#include <vector>

namespace etrace::agent::policy {

struct TierProposal {
	uint32_t sample_percent = 100;
	uint32_t max_events_per_interval = 20000;
	bool allow_enhanced = true;
	bool allow_trace_stacks = true;
};

struct NodeSignals {
	bool identity_changed = false;
	bool permit_expired_or_revoked = false;
	bool hard_limit_exceeded = false;
	bool bpf_measurement_missing = false;
	bool counter_wrapped = false;
	double budget_utilization = 0.0;
	bool trace_saturated = false;
};

struct ArbiterState {
	uint32_t sample_percent = 5;
	uint32_t max_events_per_interval = 1500;
	bool enhanced_enabled = false;
	bool trace_stacks_enabled = true;
	bool withdrawn_to_on_demand = false;
	std::string reason;

	bool same_controls(const ArbiterState& other) const noexcept {
		return sample_percent == other.sample_percent &&
		       max_events_per_interval == other.max_events_per_interval &&
		       enhanced_enabled == other.enhanced_enabled &&
		       trace_stacks_enabled == other.trace_stacks_enabled &&
		       withdrawn_to_on_demand == other.withdrawn_to_on_demand;
	}
};

struct ArbiterAuditRecord {
	ArbiterState selected;
	ArbiterState readback;
	bool verified = false;
};

class NodePolicyArbiter {
public:
	static constexpr double kSoftWarningRatio = 0.80;
	static constexpr double kRecoveryRatio = 0.60;

	NodePolicyArbiter(std::vector<uint32_t> ladder, uint32_t startup_ceiling_percent,
	                  uint32_t healthy_windows_for_recovery = 6);

	static TierProposal intersect_proposals(std::span<const TierProposal> proposals);
	ArbiterState evaluate(const NodeSignals& signals, std::span<const TierProposal> proposals);
	ArbiterAuditRecord verify_readback(const ArbiterState& selected, const ArbiterState& readback);

private:
	size_t ceiling_index(uint32_t max_percent) const;

	std::vector<uint32_t> ladder_;
	uint32_t startup_ceiling_;
	uint32_t healthy_windows_required_;
	size_t current_idx_ = 0;
	uint32_t healthy_streak_ = 0;
	ArbiterState state_{};
};

}  // namespace etrace::agent::policy
