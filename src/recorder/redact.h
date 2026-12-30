#pragma once

#include "recorder/archive.h"

namespace etrace::recorder {
// Exports pseudonymous, unverified observations for offline regression only.
std::string redact(const ArchiveReader& reader, const std::filesystem::path& output);
}  // namespace etrace::recorder
