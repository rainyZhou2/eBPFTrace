#pragma once

#include <cstddef>

namespace etrace::protobuf_limits {
inline constexpr int depth = 32;
inline constexpr std::size_t messages = 524288;
inline constexpr std::size_t fields = 4000000;
}  // namespace etrace::protobuf_limits
