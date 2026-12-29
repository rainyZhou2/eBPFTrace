#pragma once
#include "storage/causality.h"

namespace etrace::collector {
bool valid_delivery_correction(const causality::v1::PlanOutcome& original, const causality::v1::PlanOutcome& update);
bool verify_samples(const causality::v1::WindowInput& input, const causality::v1::CaptureTrigger& trigger,
                    const causality::v1::Event& scope);
struct TriggerThresholds {
	uint64_t wait_ns = 0, p99_ns = 0, step_ns = 0, ttft_ns = 0, tpot_ns = 0;
};
std::optional<causality::v1::DiagnosisRequest> capture_request(const causality::v1::FactBatch& batch,
                                                               const causality::v1::PlanAssignment* assignment,
                                                               int64_t now,
                                                               const TriggerThresholds& thresholds = {1, 1, 1, 1, 1});
bool submit_capture(causality::Repository& repo, std::string_view tenant, const causality::v1::FactBatch& batch,
                    int64_t now, const TriggerThresholds& thresholds);
std::optional<causality::v1::PlanAssignment> grant_for(causality::Repository& repo, std::string_view tenant,
                                                       std::string_view id, uint64_t revision, uint64_t fence);
}  // namespace etrace::collector
