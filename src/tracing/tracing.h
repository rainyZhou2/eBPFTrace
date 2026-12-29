#pragma once

#include <map>
#include <memory>
#include <string>
#include <vector>

#include "platform/config.h"
#include "platform/error.h"
#include "platform/time.h"

namespace etrace::storage {
class Reader;
}

namespace etrace::tracing {

class NotFound : public Error {
public:
	NotFound() : Error("trace not found") {}
};

class PermissionDenied : public Error {
public:
	PermissionDenied() : Error("trace backend denied access") {}
};

class PartialResponse : public Error {
public:
	PartialResponse() : Error("incomplete or conflicting trace response") {}
};

class Unsupported : public Error {
public:
	explicit Unsupported(const std::string& msg) : Error(msg) {}
};

struct Span {
	std::string span_id;
	std::string parent_id;
	std::string name;
	std::string service;
	Time start{};
	Time end{};
	std::map<std::string, std::string> attrs;

	Duration duration() const { return end - start; }
};

struct SearchQuery {
	std::string query;  // TraceQL query (for Tempo) or service/operation filter
	std::string service;
	std::string operation;
	Time start{};
	Time end{};
	Duration min_duration{0};
	Duration max_duration{0};
	int limit = 20;
};

struct TraceSummary {
	std::string trace_id;
	std::string root_service;
	std::string root_name;
	Time start{};
	uint64_t duration_ns = 0;
	uint32_t span_count = 0;
};

// Backend fetches spans of a trace from an external or internal tracing system
// so that off-CPU intervals can be placed on the request's span tree.
class Backend {
public:
	virtual ~Backend() = default;
	// trace throws NotFound for unknown traces and Error otherwise.
	virtual std::vector<Span> trace(const std::string& trace_id) = 0;
	virtual bool supports_search() const noexcept { return false; }
	virtual std::vector<TraceSummary> search(const SearchQuery&) {
		throw Unsupported("trace search is not supported by the configured trace backend");
	}
};

void check_http_status(int status);

// open returns nullptr when no driver is configured. Supported drivers:
// "jaeger", "tempo", and "storage" (when reader != nullptr).
std::unique_ptr<Backend> open(const config::Plugin& cfg, storage::Reader* reader = nullptr);

}  // namespace etrace::tracing
