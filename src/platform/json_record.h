#pragma once

#include <nlohmann/json_fwd.hpp>
#include <string_view>

namespace etrace {
nlohmann::json parse_flat_record(std::string_view text);
}
