#pragma once

#include <nlohmann/json_fwd.hpp>
#include "causality/v1/diagnosis.pb.h"
#include "storage/evidence.h"

namespace etrace::query {
std::optional<nlohmann::json> original_wait(storage::EvidenceReader& reader, std::string_view tenant,
                                            const causality::v1::Diagnosis& report, std::string_view ref);
}  // namespace etrace::query
