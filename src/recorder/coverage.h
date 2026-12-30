#pragma once

#include <string_view>

#include "causality/v1/events.pb.h"

namespace etrace::recorder {
std::string_view observed_source(const causality::v1::Event& event);
}  // namespace etrace::recorder
