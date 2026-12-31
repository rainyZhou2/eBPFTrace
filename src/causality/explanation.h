#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

#include "causality/engine.h"

namespace etrace::causality {

struct EdgeExplanation {
	std::string claim_id;
	std::string tenant;
	std::string job_id;
	uint64_t revision = 0;
	std::string rule_id;
	std::string rule_version;
	std::string predicate;
	v1::EventId prerequisite;
	v1::EventId dependent;
	std::vector<v1::EventId> evidence_refs;
	std::vector<v1::EventId> alternatives;
	std::vector<v1::EventId> contradicting_refs;
	std::vector<std::string> missing;
	v1::EvidenceGrade grade = v1::EVIDENCE_GRADE_UNSPECIFIED;
	std::string reason;
	std::string decision;
};

struct EdgeExplanationReport {
	std::vector<EdgeExplanation> explanations;
	bool truncated = false;
	size_t witness_bytes = 0;
};

struct FalsifiabilityAudit {
	bool passed = false;
	bool proof_removal_verified = false;
	bool unrelated_decoy_invariant = false;
	bool conflict_quarantine_verified = false;
	v1::WindowInput without_proof_window;
	v1::WindowInput decoy_window;
	v1::WindowInput conflict_window;
	std::vector<std::string> failure_reasons;
};

EdgeExplanationReport explain_edges(const v1::WindowInput& window, const v1::Diagnosis& diagnosis,
                                    const SolveBudget& budget = {});

FalsifiabilityAudit audit_falsifiability(const v1::WindowInput& baseline_window, const SolveBudget& budget = {});

}  // namespace etrace::causality
