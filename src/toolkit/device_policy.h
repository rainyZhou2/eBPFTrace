#pragma once

#include <filesystem>
#include <string_view>
#include <vector>
#include "causality/engine.h"
#include "recorder/archive.h"

namespace etrace::toolkit {
std::vector<causality::DeviceSource> read_device_policy(const std::filesystem::path& path, std::string_view digest,
                                                        const recorder::ArchiveReader& reader);
}
