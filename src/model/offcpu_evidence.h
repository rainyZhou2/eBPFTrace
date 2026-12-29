#pragma once

#include "model/model.h"

namespace etrace::model {
std::string offcpu_evidence_id(const Batch& batch, std::string_view job, size_t ordinal);
}  // namespace etrace::model
