#pragma once

#include <cstddef>
#include <filesystem>
#include <string>

namespace etrace::capture {

std::string read_authority_file(const std::filesystem::path& path, size_t limit);

}  // namespace etrace::capture
