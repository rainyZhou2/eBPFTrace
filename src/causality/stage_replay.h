#pragma once

#include <functional>
#include <optional>
#include <string_view>

#include "causality/engine.h"
#include "causality/v1/service.pb.h"

namespace etrace::causality {
// Reads [begin, end) at the caller's immutable cutoff with the remaining event and byte limits.
using StageLoader = std::function<v1::WindowInput(int64_t, int64_t, size_t, size_t)>;

enum class WindowRead { direct, staged, fallback, exhausted, interrupted };

struct LoadedWindow {
	WindowRead status;
	v1::WindowInput input;
};

LoadedWindow load_worker_window(std::string_view tenant, const v1::DiagnosisRequest& request, uint64_t revision,
                                int64_t cutoff, const SolveBudget& budget, const StageLoader& load);

std::optional<v1::WindowInput> load_collective_stages(std::string_view tenant, const v1::DiagnosisRequest& request,
                                                      uint64_t revision, int64_t cutoff, const SolveBudget& budget,
                                                      const StageLoader& load);

v1::Diagnosis replay_stages(v1::WindowInput preceding, v1::WindowInput current, SolveBudget budget = {});
}  // namespace etrace::causality
