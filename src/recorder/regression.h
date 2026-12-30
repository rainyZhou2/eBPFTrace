#pragma once

#include "causality/engine.h"
#include "recorder/archive.h"

namespace etrace::recorder {
std::string regression(const ArchiveReader&, const std::filesystem::path& output,
                       const causality::SolveBudget& budget = {});
}  // namespace etrace::recorder
