#include "core/causality/requirements.h"

#include <algorithm>
#include <set>

namespace etrace::causality {
namespace {

bool spans_cover(CoverageInterval target, std::vector<CoverageInterval> spans, bool& malformed) {
	malformed = false;
	if (target.begin_ns >= target.end_ns) {
		malformed = true;
		return false;
	}
	for (const auto& span : spans) {
		if (span.begin_ns >= span.end_ns) {
			malformed = true;
			return false;
		}
	}
	std::ranges::sort(spans, [](const CoverageInterval& a, const CoverageInterval& b) {
		return std::tie(a.begin_ns, a.end_ns) < std::tie(b.begin_ns, b.end_ns);
	});
	int64_t cursor = target.begin_ns;
	for (const auto& span : spans) {
		if (span.begin_ns > cursor)
			return false;
		cursor = std::max(cursor, span.end_ns);
		if (cursor >= target.end_ns)
			return true;
	}
	return false;
}

}  // namespace

CompiledRequirements compile_requirements(DiagnosisClaim claim) {
	switch (claim) {
		case DiagnosisClaim::thread_wait_split:
			return {
			        .claim = claim,
			        .alternatives = {{{"thread_generation", "switch_out", "wakeup_success", "switch_in",
			                           "same_domain_clock"}}},
			        .fallback_scope = "offcpu_total_only",
			};
		case DiagnosisClaim::lock_holder_handoff:
			return {
			        .claim = claim,
			        .alternatives = {{{"thread_generation", "lock_object_generation", "lock_acquire",
			                           "lock_release", "wait_handoff", "same_domain_clock"}}},
			        .fallback_scope = "waker_candidate_only",
			};
		case DiagnosisClaim::step_or_request_tail:
			return {
			        .claim = claim,
			        .alternatives = {{{"attempt_scope", "step_or_request_bounds", "dependency_consumption",
			                           "competing_branches"}}},
			        .fallback_scope = "local_stage_correlation_only",
			};
		case DiagnosisClaim::nccl_slow_rank:
			return {
			        .claim = claim,
			        .alternatives = {{{"frozen_membership", "communicator_epoch", "collective_sequence",
			                           "all_member_arrivals", "collective_consumption"}}},
			        .fallback_scope = "observed_members_partial",
			};
		case DiagnosisClaim::gpu_exposed_stall:
			return {
			        .claim = claim,
			        .alternatives = {{{"device_ownership", "context_stream_generation",
			                           "protocol_blocked_witness", "activity_coverage",
			                           "calibrated_clock"}}},
			        .fallback_scope = "host_wait_only",
			};
		case DiagnosisClaim::checkpoint_step_delay:
			return {
			        .claim = claim,
			        .alternatives = {{{"checkpoint_identity", "storage_device_ack", "commit_gate",
			                           "explicit_join", "comparable_controls"}}},
			        .fallback_scope = "resource_exposure_only",
			};
		case DiagnosisClaim::caller_function:
			return {
			        .claim = claim,
			        .alternatives = {{{"event_callstack", "versioned_symbols"}}},
			        .fallback_scope = "path_without_symbol",
			};
		case DiagnosisClaim::recoverable_benefit:
			return {
			        .claim = claim,
			        .alternatives = {{{"domain_applicability", "paired_intervention", "independent_holdout",
			                           "publication_grant"}}},
			        .fallback_scope = "uncalibrated_no_benefit",
			};
	}
	return {.claim = claim, .alternatives = {}, .fallback_scope = "unsupported_claim"};
}

CoverageVerification verify_role_receipts(const std::map<std::string, std::string>& expected_role_keys,
                                          std::span<const RoleProofReceipt> receipts, CoverageInterval window) {
	if (expected_role_keys.empty() || window.begin_ns >= window.end_ns)
		return {.verdict = CoverageVerdict::invalid};

	std::set<std::string> seen;
	std::vector<std::string> degraded;
	for (const auto& receipt : receipts) {
		if (!seen.insert(receipt.role).second)
			return {.verdict = CoverageVerdict::invalid};
		const auto expected = expected_role_keys.find(receipt.role);
		if (expected == expected_role_keys.end() || expected->second != receipt.source_key)
			return {.verdict = CoverageVerdict::invalid};
		for (const auto& gap : receipt.gaps) {
			if (gap.begin_ns >= gap.end_ns)
				return {.verdict = CoverageVerdict::invalid};
		}
		bool malformed = false;
		const bool covered = spans_cover(window, receipt.spans, malformed);
		if (malformed)
			return {.verdict = CoverageVerdict::invalid};
		const bool has_internal_gap = std::ranges::any_of(receipt.gaps, [&](const CoverageInterval& gap) {
			return gap.begin_ns < window.end_ns && window.begin_ns < gap.end_ns;
		});
		if (!receipt.closed || receipt.sampled || receipt.unlocated_loss || !covered || has_internal_gap)
			degraded.push_back(receipt.role);
	}

	std::vector<std::string> missing;
	for (const auto& [role, _] : expected_role_keys) {
		if (!seen.contains(role))
			missing.push_back(role);
	}

	if (!missing.empty() || !degraded.empty()) {
		return {
		        .verdict = CoverageVerdict::partial,
		        .missing_roles = std::move(missing),
		        .degraded_roles = std::move(degraded),
		};
	}
	return {.verdict = CoverageVerdict::covered};
}

CoverageVerification verify_coverage(const CompiledRequirements& requirements,
                                     const std::map<std::string, std::string>& authorized_role_keys,
                                     std::span<const RoleProofReceipt> receipts, CoverageInterval window) {
	if (requirements.alternatives.empty() || window.begin_ns >= window.end_ns)
		return {.verdict = CoverageVerdict::invalid};

	std::set<std::string> seen_receipts;
	for (const auto& receipt : receipts) {
		if (!seen_receipts.insert(receipt.role).second)
			return {.verdict = CoverageVerdict::invalid};
		const auto auth = authorized_role_keys.find(receipt.role);
		if (auth == authorized_role_keys.end() || auth->second != receipt.source_key)
			return {.verdict = CoverageVerdict::invalid};
		for (const auto& span : receipt.spans) {
			if (span.begin_ns >= span.end_ns)
				return {.verdict = CoverageVerdict::invalid};
		}
		for (const auto& gap : receipt.gaps) {
			if (gap.begin_ns >= gap.end_ns)
				return {.verdict = CoverageVerdict::invalid};
		}
	}

	CoverageVerification best{
	        .verdict = CoverageVerdict::partial,
	        .permitted_fallback = requirements.fallback_scope,
	};
	bool initialized = false;

	for (const auto& alt : requirements.alternatives) {
		if (alt.required_roles.empty())
			return {.verdict = CoverageVerdict::invalid};
		std::map<std::string, std::string> subset_expected;
		std::vector<std::string> unauth_missing;
		for (const auto& role : alt.required_roles) {
			if (const auto it = authorized_role_keys.find(role); it != authorized_role_keys.end())
				subset_expected.emplace(role, it->second);
			else
				unauth_missing.push_back(role);
		}
		std::vector<RoleProofReceipt> subset_receipts;
		for (const auto& receipt : receipts) {
			if (subset_expected.contains(receipt.role))
				subset_receipts.push_back(receipt);
		}
		CoverageVerification candidate;
		if (subset_expected.empty()) {
			candidate.verdict = CoverageVerdict::partial;
			candidate.missing_roles = std::move(unauth_missing);
		} else {
			candidate = verify_role_receipts(subset_expected, subset_receipts, window);
			if (candidate.verdict == CoverageVerdict::invalid)
				return candidate;
			if (!unauth_missing.empty()) {
				candidate.verdict = CoverageVerdict::partial;
				candidate.missing_roles.insert(candidate.missing_roles.end(), unauth_missing.begin(),
				                               unauth_missing.end());
				std::ranges::sort(candidate.missing_roles);
			}
		}
		if (candidate.verdict == CoverageVerdict::covered)
			return candidate;
		candidate.permitted_fallback = requirements.fallback_scope;
		if (!initialized || (candidate.missing_roles.size() + candidate.degraded_roles.size() <
		                     best.missing_roles.size() + best.degraded_roles.size())) {
			best = std::move(candidate);
			initialized = true;
		}
	}
	return best;
}

}  // namespace etrace::causality
