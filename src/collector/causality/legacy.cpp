#include "collector/causality/legacy.h"

#include <string>

#include "model/offcpu_evidence.h"
#include "platform/digest.h"

namespace etrace::collector {
namespace {

std::string source_id(const model::Batch& batch) {
	std::string input;
	for (const auto* component : {&batch.resource.node, &batch.resource.agent_id, &batch.id}) {
		input += std::to_string(component->size());
		input += ':';
		input += *component;
	}
	return "legacy-" + sha256_hex(input);
}

void stamp(causality::v1::ClockStamp& stamp, Time time) {
	const auto ns = unix_nano(time);
	stamp.set_domain("legacy_wall_projection");
	stamp.set_calibration_epoch(1);
	stamp.set_normalized_ns(ns);
	stamp.set_raw_ns(static_cast<uint64_t>(ns));
}

}  // namespace

void write_legacy_observations(causality::FactWriter& writer, std::string_view tenant, const model::Batch& batch) {
	namespace v1 = causality::v1;
	auto job = batch.resource.labels.find("job_attempt");
	if (job == batch.resource.labels.end() || job->second.empty() || job->second.size() > 128 ||
	    batch.events.empty() || batch.resource.node.empty() || batch.resource.node.size() > 256) {
		return;
	}
	const auto source = source_id(batch);
	v1::FactBatch facts;
	auto flush = [&] {
		if (!facts.events().empty()) {
			facts.set_batch_id(source + "-" + std::to_string(facts.events(0).id().sequence()));
			writer.write_facts(tenant, facts);
			facts.Clear();
		}
	};
	for (size_t i = 0; i < batch.events.size(); ++i) {
		const auto& legacy = batch.events[i];
		if (unix_nano(legacy.start) < 0 || legacy.end < legacy.start) {
			continue;
		}
		auto* event = facts.add_events();
		event->set_schema_version(1);
		event->set_provider("etrace.offcpu");
		if (legacy.trace.valid()) {
			event->set_trace_id(legacy.trace.trace_id.data(), legacy.trace.trace_id.size());
			event->set_span_id(legacy.trace.span_id.data(), legacy.trace.span_id.size());
		}
		event->set_host_id(batch.resource.node);
		event->set_job_id(job->second);
		event->mutable_id()->set_source_instance(source);
		event->mutable_id()->set_sequence(i + 1);
		stamp(*event->mutable_stamp(), legacy.start);
		auto* interval = event->mutable_observation();
		stamp(*interval->mutable_end(), legacy.end);
		interval->set_evidence_ref(legacy.evidence_id.empty() ? model::offcpu_evidence_id(batch, job->second, i)
		                                                      : legacy.evidence_id);
		switch (legacy.reason) {
			case model::OffCPUReason::blocked:
				interval->set_kind(v1::ObservedInterval::OFF_CPU_BLOCKED);
				break;
			case model::OffCPUReason::preempted:
				interval->set_kind(v1::ObservedInterval::OFF_CPU_PREEMPTED);
				break;
			case model::OffCPUReason::gpu:
				interval->set_kind(v1::ObservedInterval::GPU_HOST_WAIT);
				break;
			default:
				break;
		}
		if (static_cast<size_t>(facts.events_size()) >= causality::kFactBatchLimit) {
			flush();
		}
	}
	flush();
}

}  // namespace etrace::collector
