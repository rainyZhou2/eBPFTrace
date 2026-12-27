#pragma once

#include "causality/solved.h"

namespace etrace::causality::detail {
void assess_delay(const Solved& result, const Window& window, const std::vector<size_t>& reverse_path,
                  v1::ImpactTarget& target);
}
