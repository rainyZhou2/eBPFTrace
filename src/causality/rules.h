#pragma once

#include "causality/window.h"

namespace etrace::causality {

v1::DependencyEdge evaluate(const Window& window, const v1::Event& dependent, const v1::Dependency& binding);

}  // namespace etrace::causality
