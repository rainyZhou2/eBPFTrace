#include "query/original_wait.h"

#include "platform/hex.h"
#include "query/json.h"

namespace etrace::query {
storage::EvidenceLookup find_wait(storage::Reader& reader, const std::string& node, uint32_t pid, uint32_t tid,
                                  int64_t start_ns) {
	storage::EventQuery q;
	q.filter.node = node;
	q.filter.pid = pid;
	q.tid = tid;
	q.start_ns = start_ns;
	q.limit = 2;
	auto rows = reader.events(q);
	if (rows.empty())
		return {storage::EvidenceState::missing, {}};
	const auto& row = rows.front();
	if (rows.size() != 1 || row.node != node || row.pid != pid || row.tid != tid ||
	    unix_nano(row.start) != start_ns)
		return {storage::EvidenceState::conflict, {}};
	return {storage::EvidenceState::available, std::move(rows.front())};
}

std::optional<pprof::Profile> wait_profile(const storage::Event& event, std::string origin) {
	if (event.stack.empty() || unix_nano(event.start) < 0 || event.end <= event.start)
		return std::nullopt;
	pprof::Profile p;
	p.sample_types = {{event.reason == "gpu" ? "gpu_wait" : "off_cpu", "nanoseconds"}, {"waits", "count"}};
	p.period_type = p.sample_types.front();
	p.time_nanos = unix_nano(event.start);
	p.duration_nanos = (event.end - event.start).count();
	auto& sample = p.samples.emplace_back();
	sample.stack = event.stack;
	sample.values = {p.duration_nanos, 1};
	sample.labels = {{"etrace.origin", std::move(origin)},
	                 {"etrace.provider", "etrace.offcpu"},
	                 {"etrace.conversion.version", "1"},
	                 {"etrace.evidence.kind", "observation"},
	                 {"host.name", event.node},
	                 {"process.pid", std::to_string(event.pid)},
	                 {"thread.id", std::to_string(event.tid)}};
	if (!event.trace_id.empty())
		sample.labels["trace_id"] = event.trace_id;
	if (!event.span_id.empty())
		sample.labels["span_id"] = event.span_id;
	return p;
}

std::optional<storage::EvidenceLookup> original_wait(storage::EvidenceReader& reader, std::string_view tenant,
                                                     const causality::v1::Diagnosis& report, std::string_view ref) {
	if (!is_lower_hex(ref, 64) || report.job_id().empty() || !report.graph_revision())
		return std::nullopt;
	const causality::v1::GraphNode* source = nullptr;
	for (const auto& node : report.nodes()) {
		if (node.evidence_ref() != ref)
			continue;
		if (node.provider() != "etrace.offcpu" || node.host().empty() || !node.has_begin() ||
		    node.begin().raw_ns() > INT64_MAX ||
		    (node.begin().domain() != "unix" && node.begin().domain() != "legacy_wall_projection") ||
		    (source && (node.host() != source->host() || node.begin().raw_ns() != source->begin().raw_ns())))
			return std::nullopt;
		source = &node;
	}
	if (!source)
		return std::nullopt;
	auto result = reader.lookup_evidence(
	        {tenant, report.job_id(), source->host(), ref, static_cast<int64_t>(source->begin().raw_ns())});
	if (result.state == storage::EvidenceState::available) {
		const auto& event = result.event.value();
		if (event.node != source->host() ||
		    unix_nano(event.start) != static_cast<int64_t>(source->begin().raw_ns()) ||
		    (!source->trace_id().empty() && source->trace_id() != event.trace_id) ||
		    (!source->span_id().empty() && source->span_id() != event.span_id))
			throw Error("offcpu evidence scope mismatch");
	}
	return result;
}

nlohmann::json wait_json(const storage::EvidenceLookup& result, uint64_t revision, std::string_view ref) {
	nlohmann::json body{{"graph_revision", std::to_string(revision)}, {"evidence_ref", ref}};
	switch (result.state) {
		case storage::EvidenceState::available: {
			const auto& event = result.event.value();

			body["status"] = "AVAILABLE";
			body["event"] = to_json(event);
			body["event"]["pod_uid"] = event.pod_uid;
			break;
		}
		case storage::EvidenceState::expired:
			body["status"] = "EXPIRED";
			break;
		case storage::EvidenceState::missing:
			body["status"] = "MISSING";
			break;
		case storage::EvidenceState::conflict:
			body["status"] = "CONFLICT";
			break;
	}
	return body;
}
}  // namespace etrace::query
