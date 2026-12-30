#pragma once

#include <string_view>
#include <vector>
#include "causality/v1/events.pb.h"

namespace etrace::agent {

inline constexpr std::string_view latency_magic = "ETL1";
std::vector<causality::v1::Event> decode_latency_frame(std::string_view bytes, std::string_view job,
                                                       std::string_view host);

}  // namespace etrace::agent
