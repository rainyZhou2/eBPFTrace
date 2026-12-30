#pragma once

#include <optional>

#include "causality/v1/service.pb.h"

namespace etrace::causality {
bool verify_samples(const causality::v1::WindowInput& input, const causality::v1::CaptureTrigger& trigger,
                    const causality::v1::Event& scope);
struct TriggerThresholds {
	uint64_t wait_ns = 0, p99_ns = 0, step_ns = 0, ttft_ns = 0, tpot_ns = 0;
};
std::optional<causality::v1::DiagnosisRequest> capture_request(const causality::v1::FactBatch& batch,
                                                               const causality::v1::PlanAssignment* assignment,
                                                               int64_t now,
                                                               const TriggerThresholds& thresholds = {1, 1, 1, 1, 1});
}  // namespace etrace::causality
