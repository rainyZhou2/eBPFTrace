#pragma once

#include <map>
#include <set>

#include "causality/engine.h"
#include "core/causality/facts.h"

namespace etrace::causality {

struct Window;
void measure_stalls(v1::Diagnosis& diagnosis, const v1::WindowInput& input, const Window& window,
                    std::set<EventKey>& evidence, const SolveBudget& budget);

}  // namespace etrace::causality
