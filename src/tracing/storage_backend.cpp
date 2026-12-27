#include "tracing/storage_backend.h"

namespace etrace::tracing::store {

Backend::Backend(storage::Reader& reader) : reader_(reader) {}

std::vector<Span> Backend::trace(const std::string& trace_id) {
	auto stored = reader_.trace_spans(trace_id);
	if (stored.empty()) {
		throw NotFound();
	}
	std::vector<Span> out;
	out.reserve(stored.size());
	for (auto& s : stored) {
		out.push_back(Span{std::move(s.span_id), std::move(s.parent_id), std::move(s.name),
		                   std::move(s.service), s.start, s.end, std::move(s.attrs)});
	}
	return out;
}

std::vector<TraceSummary> Backend::search(const SearchQuery& q) {
	storage::TraceSearch sq;
	sq.from = q.start;
	sq.to = q.end;
	sq.service = q.service;
	sq.operation = q.operation;
	sq.min_duration = q.min_duration;
	sq.max_duration = q.max_duration;
	sq.limit = q.limit;
	auto recs = reader_.search_traces(sq);
	std::vector<TraceSummary> out;
	out.reserve(recs.size());
	for (auto& r : recs) {
		out.push_back(TraceSummary{std::move(r.trace_id), std::move(r.root_service), std::move(r.root_name),
		                           r.start, r.duration_ns, r.span_count});
	}
	return out;
}

}  // namespace etrace::tracing::store
