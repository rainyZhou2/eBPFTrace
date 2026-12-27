#pragma once
#include "causality/solved.h"

namespace etrace::causality::detail {
bool bind_replica_races(Solved& result, const v1::WindowInput& input, const SolveBudget& budget,
                        std::map<size_t, size_t>& thresholds);
bool progress_modeled(const Solved& result, size_t node);
std::optional<uint64_t> gpu_busy_time(const Solved& result, const std::vector<uint64_t>& durations,
                                      const std::vector<uint64_t>& finishes,
                                      const std::map<size_t, uint64_t>& reductions);
}  // namespace etrace::causality::detail
