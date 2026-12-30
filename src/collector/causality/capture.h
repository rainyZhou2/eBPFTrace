#pragma once
#include "core/causality/trigger_validation.h"
#include "storage/causality.h"

namespace etrace::collector {
bool valid_delivery_correction(const causality::v1::PlanOutcome& original, const causality::v1::PlanOutcome& update);
using causality::capture_request;
using causality::TriggerThresholds;
using causality::verify_samples;
bool submit_capture(causality::Repository& repo, std::string_view tenant, const causality::v1::FactBatch& batch,
                    int64_t now, const TriggerThresholds& thresholds);
std::optional<causality::v1::PlanAssignment> grant_for(causality::Repository& repo, std::string_view tenant,
                                                       std::string_view id, uint64_t revision, uint64_t fence);
}  // namespace etrace::collector
