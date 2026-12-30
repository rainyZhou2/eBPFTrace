#pragma once

#include <string>
#include <vector>
#include "causality/engine.h"
#include "causality/v1/service.pb.h"

namespace etrace::causality {
std::vector<DeviceSource> inventory_at(const std::string& directory, std::string_view tenant,
                                       const v1::DiagnosisRequest& request, int64_t cutoff,
                                       std::vector<DeviceSource> sources, const SolveBudget* page_limits = nullptr);
}  // namespace etrace::causality
