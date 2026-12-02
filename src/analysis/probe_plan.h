#pragma once

#include <cstdint>
#include <set>
#include <string>

#include "causality/v1/diagnosis.pb.h"

namespace etrace::causality {

v1::ProbePlan plan_probes(const v1::Event& observation, const std::set<std::string>& gaps, uint32_t event_budget,
                          uint32_t source_budget, uint32_t ttl_seconds);

}  // namespace etrace::causality
