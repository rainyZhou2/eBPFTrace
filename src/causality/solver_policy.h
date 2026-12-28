#pragma once
#include "causality/engine.h"

namespace etrace::causality {
inline constexpr char kSolverAlgorithm[] = "graph-v4";
inline constexpr char kExecutionRules[] = "execution-v2";
void pin_solver_policy(v1::WindowInput& input, const SolveBudget& budget);
bool restore_solver_policy(const v1::WindowInput& input, SolveBudget& budget);
}  // namespace etrace::causality
