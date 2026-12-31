#pragma once

#include <cstdint>
#include <map>
#include <span>
#include <string>
#include <vector>

#include "core/causality/common_coverage.h"

namespace etrace::causality {

enum class DiagnosisClaim : uint8_t {
	thread_wait_split = 0,
	lock_holder_handoff = 1,
	step_or_request_tail = 2,
	nccl_slow_rank = 3,
	gpu_exposed_stall = 4,
	checkpoint_step_delay = 5,
	caller_function = 6,
	recoverable_benefit = 7,
};

struct AlternativeRequirementSet {
	std::vector<std::string> required_roles;
};

struct CompiledRequirements {
	DiagnosisClaim claim = DiagnosisClaim::thread_wait_split;
	std::vector<AlternativeRequirementSet> alternatives;
	std::string fallback_scope;
};

struct RoleProofReceipt {
	std::string role;
	std::string source_key;
	std::vector<CoverageInterval> spans;
	std::vector<CoverageInterval> gaps;
	bool closed = true;
	bool sampled = false;
	bool unlocated_loss = false;
};

enum class CoverageVerdict : uint8_t {
	covered = 0,
	partial = 1,
	invalid = 2,
};

struct CoverageVerification {
	CoverageVerdict verdict = CoverageVerdict::invalid;
	std::vector<std::string> missing_roles;
	std::vector<std::string> degraded_roles;
	std::string permitted_fallback;
};

CompiledRequirements compile_requirements(DiagnosisClaim claim);

CoverageVerification verify_role_receipts(const std::map<std::string, std::string>& expected_role_keys,
                                          std::span<const RoleProofReceipt> receipts, CoverageInterval window);

CoverageVerification verify_coverage(const CompiledRequirements& requirements,
                                     const std::map<std::string, std::string>& authorized_role_keys,
                                     std::span<const RoleProofReceipt> receipts, CoverageInterval window);

}  // namespace etrace::causality
