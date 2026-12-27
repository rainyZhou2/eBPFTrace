#pragma once

#include <set>
#include "causality/engine.h"

namespace etrace::causality {
struct Window;
namespace detail {
struct Solved;
bool impact_target(const v1::Event& event);
void finish_impact(Solved& solved, const Window& window, const v1::ImpactFilter& filter, std::set<std::string>& reasons,
                   const SolveBudget& budget);
}  // namespace detail

v1::Diagnosis solve_impact(const v1::WindowInput& input, const v1::ImpactFilter& filter, const SolveBudget& budget);
}  // namespace etrace::causality
