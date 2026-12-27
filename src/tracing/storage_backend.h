#pragma once

#include "storage/storage.h"
#include "tracing/tracing.h"

namespace etrace::tracing::store {

struct Options {
	void validate() const {}
};

inline void decode_fields(config::Fields&, Options&) {}

// Backend reads OTLP spans persisted directly in eTrace's storage::Reader
// (ClickHouse or in-memory), eliminating any external Jaeger/Tempo dependency.
class Backend : public tracing::Backend {
public:
	explicit Backend(storage::Reader& reader);

	std::vector<Span> trace(const std::string& trace_id) override;
	bool supports_search() const noexcept override { return true; }
	std::vector<TraceSummary> search(const SearchQuery& q) override;

private:
	storage::Reader& reader_;
};

}  // namespace etrace::tracing::store
