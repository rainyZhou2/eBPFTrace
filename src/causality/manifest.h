#pragma once
#include "causality/v1/events.pb.h"

namespace etrace::causality {
void seal_snapshot(v1::WindowInput& input, int64_t cutoff);
bool verify_manifest(const v1::WindowInput& input);
}  // namespace etrace::causality
