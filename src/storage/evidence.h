#pragma once

#include <optional>
#include "storage/storage.h"

namespace etrace::storage {
struct EvidenceKey {
	std::string_view tenant;
	std::string_view job;
	std::string_view host;
	std::string_view id;
	int64_t start_ns;
};

enum class EvidenceState { available, missing, expired, conflict };

struct EvidenceLookup {
	EvidenceState state;
	std::optional<Event> event;
};

class EvidenceReader {
public:
	virtual ~EvidenceReader() = default;
	virtual EvidenceLookup lookup_evidence(const EvidenceKey& key) = 0;
};
}  // namespace etrace::storage
