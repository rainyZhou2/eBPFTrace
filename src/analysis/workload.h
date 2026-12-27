#pragma once

#include <map>
#include <set>

#include "causality/v1/diagnosis.pb.h"
#include "core/causality/facts.h"

namespace etrace::causality {

void measure_workload(v1::Diagnosis& out, const v1::Event& target, const std::map<EventKey, const v1::Event*>& events,
                      std::set<EventKey>& evidence);
}  // namespace etrace::causality
