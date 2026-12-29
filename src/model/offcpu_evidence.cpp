#include "model/offcpu_evidence.h"

#include <format>
#include "platform/digest.h"

namespace etrace::model {
std::string offcpu_evidence_id(const Batch& batch, std::string_view job, size_t ordinal) {
	const auto& event = batch.events.at(ordinal);
	std::string identity = "etrace.offcpu/v1";
	for (std::string_view part :
	     {job, std::string_view(batch.resource.node), std::string_view(batch.resource.agent_id),
	      std::string_view(batch.original_batch_id.empty() ? batch.id : batch.original_batch_id)}) {
		identity += std::to_string(part.size());
		identity += ':';
		identity += part;
	}
	identity += std::format("/{}:{}:{}:{}:{}:{}", batch.event_offset + ordinal, event.task.pid, event.task.tid,
	                        unix_nano(event.start), unix_nano(event.end), static_cast<int>(event.reason));
	return sha256_hex(identity);
}
}  // namespace etrace::model
