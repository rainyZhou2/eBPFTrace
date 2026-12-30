#pragma once

#include <map>
#include "recorder/regression.h"

namespace etrace::recorder {
struct SealedWindow {
	causality::v1::WindowInput input;
	std::string digest, id;
};

SealedWindow sealed_window(const ArchiveReader&, std::optional<uint32_t> index, const causality::SolveBudget&);

struct Reduction {
	causality::v1::WindowInput input;
	pb::ReplayReceipt::Derivation lineage;
	std::map<std::pair<std::string, uint64_t>, std::string> removed;
};

Reduction reduce_window(const ArchiveReader&, const Derivation&, const causality::SolveBudget&);
}  // namespace etrace::recorder
