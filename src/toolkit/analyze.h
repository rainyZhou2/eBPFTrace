#pragma once

#include "causality/v1/shadow.pb.h"
#include "report/result.h"
#include "toolkit/replay_service.h"

namespace etrace::toolkit {
struct Request {
	causality::SolveBudget budget;
	bool derive = false;
	std::optional<uint32_t> window;
	std::optional<causality::v1::EventId> target;
	std::optional<causality::v1::ImpactFilter> impact;
	std::string device_policy_file;
	std::string device_policy_sha256;
};
report::Json analyze(const recorder::ArchiveReader& reader, const Request& request = {});
report::Json analyze_window(std::string_view data, bool impact, const causality::SolveBudget& budget);
report::Json inspect(const recorder::ArchiveReader& reader);
report::Json compare(const recorder::ArchiveReader& before, const recorder::ArchiveReader& after,
                     const Request& request = {});
report::Json rule_diff(const recorder::ArchiveReader& before, const recorder::ArchiveReader& after,
                       const Request& request = {});
std::string encode(const report::Json& result, const causality::SolveBudget& budget);
}  // namespace etrace::toolkit
