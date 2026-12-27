#pragma once

#include <string>
#include <vector>

#include "platform/config.h"
#include "platform/time.h"
#include "platform/url.h"
#include "tracing/tracing.h"

namespace etrace::tracing::tempo {

struct Options {
	std::string url;
	Duration timeout = 5s;
	std::string tenant_id;
	std::string token;
	std::string username;
	std::string password;

	void validate() const;
};

void decode_fields(config::Fields& f, Options& o);

// Backend reads traces and runs TraceQL searches against Grafana Tempo's
// native HTTP API (v2 OTLP Protobuf/JSON with v1 fallback, nanosecond
// precision, and X-Scope-OrgID multi-tenancy).
class Backend : public tracing::Backend {
public:
	explicit Backend(Options o);

	std::vector<Span> trace(const std::string& trace_id) override;
	bool supports_search() const noexcept override { return true; }
	std::vector<TraceSummary> search(const SearchQuery& q) override;

private:
	Options opts_;
	HttpUrl base_;
};

}  // namespace etrace::tracing::tempo
