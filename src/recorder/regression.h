#pragma once

#include <optional>
#include "causality/engine.h"
#include "recorder/archive.h"

namespace etrace::recorder {
std::string regression(const ArchiveReader&, const std::filesystem::path& output,
                       const causality::SolveBudget& budget = {});

struct Derivation {
	std::optional<uint32_t> window;
	std::optional<causality::v1::EventId> remove;
	std::string rules, reason;
};

struct DerivedArchive {
	std::string archive_id;
	pb::ReplayReceipt::Derivation lineage;
};

DerivedArchive derive_regression(const ArchiveReader&, const std::filesystem::path& output, const Derivation&,
                                 const causality::SolveBudget& budget = {});
}  // namespace etrace::recorder
