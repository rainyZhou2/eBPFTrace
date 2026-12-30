#pragma once

#include "causality/engine.h"
#include "causality/v1/service.pb.h"

namespace etrace::toolkit {
std::vector<causality::v1::WindowInput> build_windows(const std::vector<causality::v1::FactBatch>& batches,
                                                      const std::string& tenant, const std::string& job,
                                                      const causality::v1::EventId& target = {}, bool truncated = false,
                                                      const causality::SolveBudget& budget = {});
}
