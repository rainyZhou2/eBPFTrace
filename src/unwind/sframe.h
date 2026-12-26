#pragma once

#include <cstdint>
#include <string_view>
#include <vector>

#include "unwind/unwind.h"

namespace etrace::unwind {

inline constexpr uint16_t kSFrameMagic = 0xdee2;
inline constexpr uint8_t kSFrameVersion2 = 2;

// Parses a GNU .sframe v2 section (as produced by binutils 2.40+ / GCC -gsframe
// and consumed by Linux 6.17+ unwind_user) into normalized unwind::Row entries.
// Returns an empty vector if the section is unsupported or malformed.
std::vector<Row> parse_sframe(std::string_view data, uint64_t section_vaddr, Arch arch);

}  // namespace etrace::unwind
