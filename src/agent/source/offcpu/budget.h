#pragma once

#include <span>

#include "agent/policy/session_budget.h"
#include "agent/source/offcpu/options.h"

namespace etrace::agent::offcpu {

void apply_host_budget(std::span<Options> profiles, Duration interval, const policy::SessionResources& base);

}  // namespace etrace::agent::offcpu
