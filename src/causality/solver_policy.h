#pragma once
#include <span>
#include <string_view>
#include "causality/engine.h"

namespace etrace::causality {
inline constexpr char kSolverAlgorithm[] = "graph-v5";
inline constexpr char kExecutionRules[] = "execution-v2";
inline constexpr size_t kDeviceSourceLimit = 256;
inline constexpr size_t kTrustedMembershipLimit = 256;
[[nodiscard]] std::string_view device_source_error(std::span<const DeviceSource> registrations);
void pin_solver_policy(v1::WindowInput& input, const SolveBudget& budget);
bool restore_solver_policy(const v1::WindowInput& input, SolveBudget& budget);
// Only offline readers can replay older sealed inputs whose semantics are unchanged.
[[nodiscard]] bool supported_archive_policy(const v1::WindowInput& input);
[[nodiscard]] bool restore_archive_policy(const v1::WindowInput& input, SolveBudget& budget);
}  // namespace etrace::causality
