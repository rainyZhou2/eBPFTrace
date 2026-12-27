#pragma once

#include <cstdint>
#include <optional>
#include <set>
#include <string>

#include "causality/v1/diagnosis.pb.h"

namespace etrace::causality {

std::string plan_identifier(const std::string& id, uint64_t revision, const v1::ProbePlan& plan);

v1::ProbePlan plan_probes(const v1::Event& observation, const std::set<std::string>& gaps, uint32_t event_budget,
                          uint32_t source_budget, uint32_t ttl_seconds);

std::optional<v1::ProbePlan> authorized_plan(const v1::ProbePlan& assigned, const v1::Event& local,
                                             uint32_t event_budget, uint32_t source_budget, uint32_t remaining_seconds);

}  // namespace etrace::causality
