#pragma once

#include "causality/engine.h"
#include "causality/v1/service.pb.h"

namespace etrace::toolkit {
bool window_context(const causality::v1::Event& event);
std::optional<uint64_t> target_duration(const causality::v1::Event& event);
std::vector<causality::v1::WindowInput> build_windows(const std::vector<causality::v1::FactBatch>& batches,
                                                      const std::string& tenant, const std::string& job,
                                                      const causality::v1::EventId& target = {}, bool truncated = false,
                                                      const causality::SolveBudget& budget = {});
}  // namespace etrace::toolkit
