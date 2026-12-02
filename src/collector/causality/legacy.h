#pragma once

#include "core/causality/ingest.h"
#include "model/model.h"

namespace etrace::collector {

void write_legacy_observations(causality::FactWriter& writer, std::string_view tenant, const model::Batch& batch);

}  // namespace etrace::collector
