#pragma once

#include "causality/engine.h"

namespace etrace::causality {
v1::Diagnosis replay_stages(v1::WindowInput preceding, v1::WindowInput current, SolveBudget budget = {});
}  // namespace etrace::causality
