#include "query/original_wait.h"

#include "platform/hex.h"
#include "query/json.h"

namespace etrace::query {
std::optional<nlohmann::json> original_wait(storage::EvidenceReader& reader, std::string_view tenant,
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
	const auto result = reader.lookup_evidence(
	        {tenant, report.job_id(), source->host(), ref, static_cast<int64_t>(source->begin().raw_ns())});
	nlohmann::json body{{"graph_revision", std::to_string(report.graph_revision())}, {"evidence_ref", ref}};
	switch (result.state) {
		case storage::EvidenceState::available: {
			const auto& event = result.event.value();
			if (event.node != source->host() ||
			    unix_nano(event.start) != static_cast<int64_t>(source->begin().raw_ns()))
				throw Error("offcpu evidence scope mismatch");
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
