#pragma once

#include <string>
#include <string_view>

namespace etrace {

std::string sha256_hex(std::string_view data);

}  // namespace etrace
