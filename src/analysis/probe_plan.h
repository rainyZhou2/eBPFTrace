#pragma once

#include <cstdint>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include "causality/v1/diagnosis.pb.h"

namespace etrace::causality {
namespace v1 {
class PlanAssignment;
class DiagnosisRequest;
}  // namespace v1

std::string fenced_plan_id(const std::string& reservation_digest, uint64_t policy_epoch);
std::string plan_identifier(const std::string& id, uint64_t revision, const v1::ProbePlan& plan,
                            uint64_t policy_epoch = 0);
std::string workload_shape(const v1::WorkloadPhase& phase);
std::string comparison_key(const v1::Event& target);
std::string profile_key(const v1::ProbeProfile& profile);
void resolve_probe_trials(v1::Diagnosis& result, const v1::WindowInput& input, const v1::DiagnosisRequest& request);
void apply_probe_feedback(v1::ProbeProfile& profile, const v1::PlanAssignment& assignment);
v1::ProbeRecommendation probe_recommendation(const std::string& gap,
                                             const std::vector<const v1::CapabilitySnapshot*>& inventories = {});

v1::ProbePlan plan_probes(const v1::Event& observation, const std::set<std::string>& gaps, uint32_t event_budget,
                          uint32_t source_budget, uint32_t ttl_seconds);

std::optional<v1::ProbePlan> authorized_plan(const v1::ProbePlan& assigned, const v1::Event& local,
                                             uint32_t event_budget, uint32_t source_budget, uint32_t remaining_seconds);

}  // namespace etrace::causality
