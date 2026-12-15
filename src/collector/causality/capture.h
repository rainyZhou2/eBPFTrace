#pragma once
#include "storage/causality.h"
namespace etrace::collector {
std::optional<causality::v1::DiagnosisRequest> capture_request(const causality::v1::FactBatch& batch,
                                                               const causality::v1::PlanAssignment* assignment,
                                                               int64_t now);
bool submit_capture(causality::Repository& repo, std::string_view tenant, const causality::v1::FactBatch& batch,
                    int64_t now);
}  // namespace etrace::collector
