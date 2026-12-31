#pragma once

#include <compare>
#include <cstdint>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include "causality/engine.h"
#include "causality/impact.h"

namespace etrace::causality {
struct GateWitness {
	size_t node;
	size_t output;
	std::vector<size_t> inputs;
};

struct Attribution {
	std::vector<size_t> edges;
	std::vector<GateWitness> gates;
	std::vector<std::string> blockers;
	bool truncated = false;
};

Attribution attribution_path(const v1::WindowInput&, const v1::Diagnosis&, const SolveBudget&,
                             const v1::ImpactPath* forward = nullptr);

enum class CrossDomainLinkKind {
	intra_domain,
	device_to_request,
	request_to_commit,
	commit_to_workload,
	workload_to_gpu,
	rank_to_collective,
	collective_to_step,
	inference_pipeline,
};

struct CrossDomainHop {
	v1::NodeRef prerequisite;
	v1::NodeRef dependent;
	CrossDomainLinkKind link_kind = CrossDomainLinkKind::intra_domain;
	std::string correlation_key_kind;
	std::string rule_version;
	int64_t begin_ns = 0;
	int64_t end_ns = 0;
	std::vector<v1::EventId> evidence_refs;
	std::vector<std::string> blocker_reasons;
};

struct AttributionTargetKey {
	uint64_t job_attempt = 0;
	std::string target_instance;
	uint64_t resource_generation = 0;

	auto operator<=>(const AttributionTargetKey&) const = default;
};

struct AttributionTargetSummary {
	AttributionTargetKey key;
	v1::EventId target;
	std::string strongest_claim;
	std::optional<v1::DurationBounds> delay_bounds;
	std::optional<v1::DurationBounds> gpu_exposure_bounds;
	std::set<std::string> checkpoints;
	std::set<uint64_t> steps;
	std::set<uint32_t> ranks;
	std::set<std::string> devices;
	std::vector<std::vector<CrossDomainHop>> paths;
	std::vector<std::string> blockers;
};

struct ForwardAttributionReport {
	std::string status;
	bool truncated = false;
	bool exhaustive = false;
	std::vector<v1::EventId> ordered_hits;
	std::vector<AttributionTargetSummary> targets;
	std::vector<std::string> reasons;
};

enum class BidirectionalStatus {
	matched,
	scope_mismatch,
	cutoff_mismatch,
	target_boundary_mismatch,
	budget_truncated,
	path_diverged,
};

struct BidirectionalVerification {
	BidirectionalStatus status = BidirectionalStatus::matched;
	std::string reason;
	bool resource_confirmed_in_reverse = false;
	std::vector<CrossDomainHop> verified_reverse_hops;
};

struct InferenceLatencyMetrics {
	std::string unit_key;
	uint64_t request_attempt = 0;
	std::optional<uint64_t> client_ttft_ns;
	std::optional<uint64_t> server_queue_and_exec_ns;
	std::optional<uint64_t> mean_tpot_ns;
	uint32_t verified_reused_tokens = 0;
	std::vector<std::string> blockers;
};

[[nodiscard]] ForwardAttributionReport trace_forward_attribution(const v1::WindowInput& input,
                                                                 const v1::ImpactFilter& filter,
                                                                 const SolveBudget& budget = {});

[[nodiscard]] std::vector<CrossDomainHop> trace_reverse_attribution(const v1::WindowInput& input,
                                                                    const v1::Identity& source_resource,
                                                                    const SolveBudget& budget = {});

[[nodiscard]] BidirectionalVerification verify_bidirectional_attribution(const v1::WindowInput& forward_input,
                                                                         const v1::ImpactFilter& filter,
                                                                         const v1::WindowInput& reverse_input,
                                                                         const SolveBudget& budget = {});

[[nodiscard]] std::optional<InferenceLatencyMetrics> summarize_inference_attribution(const v1::WindowInput& input,
                                                                                     const SolveBudget& budget = {});
}  // namespace etrace::causality
