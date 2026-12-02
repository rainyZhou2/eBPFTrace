#pragma once

#include <stop_token>
#include <string_view>

#include "causality/engine.h"
#include "platform/log.h"
#include "platform/time.h"
#include "storage/causality.h"

namespace etrace::causality {

void run_worker(std::stop_token stop, Repository& repository, std::string_view tenant, Duration interval,
                const SolveBudget& budget, const log::Logger& log);

}  // namespace etrace::causality
