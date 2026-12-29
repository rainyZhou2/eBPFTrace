#pragma once

#include <nlohmann/json_fwd.hpp>
#include "causality/v1/diagnosis.pb.h"
#include "query/pprof.h"
#include "storage/evidence.h"

namespace etrace::query {
storage::EvidenceLookup find_wait(storage::Reader& reader, const std::string& node, uint32_t pid, uint32_t tid,
                                  int64_t start_ns);
std::optional<pprof::Profile> wait_profile(const storage::Event& event, std::string origin);
nlohmann::json wait_json(const storage::EvidenceLookup& result, uint64_t revision, std::string_view ref);
std::optional<storage::EvidenceLookup> original_wait(storage::EvidenceReader& reader, std::string_view tenant,
                                                     const causality::v1::Diagnosis& report, std::string_view ref);
}  // namespace etrace::query
