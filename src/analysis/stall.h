#pragma once

#include <map>
#include <set>

#include "causality/v1/diagnosis.pb.h"
#include "core/causality/facts.h"

namespace etrace::causality {

void measure_stalls(v1::Diagnosis& diagnosis, const v1::WindowInput& input,
                    const std::map<EventKey, const v1::Event*>& events, std::set<EventKey>& evidence);

}  // namespace etrace::causality
