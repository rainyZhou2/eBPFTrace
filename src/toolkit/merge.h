#pragma once

#include <filesystem>
#include "report/result.h"

namespace etrace::toolkit {
struct ReceiptInput {
	std::string file, sha256;
};
struct PreviousMerge {
	std::string file, archive_id;
};
report::Json merge(const std::filesystem::path& manifest, const std::filesystem::path& out,
                   const causality::SolveBudget& budget, const ReceiptInput& receipt = {},
                   const PreviousMerge& previous = {});
}  // namespace etrace::toolkit
