#pragma once

#include "causality/engine.h"

namespace etrace::causality {

bool matches_class(const v1::Event& event, const v1::Intervention& change);
bool valid_intervention(const v1::Intervention& change);

}  // namespace etrace::causality
