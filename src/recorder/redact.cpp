#include "recorder/redact.h"

#include <algorithm>
#include <map>
#include <random>

#include "causality/v1/service.pb.h"
#include "model/offcpu_evidence.h"
#include "platform/digest.h"
#include "platform/hex.h"
#include "recorder/validate.h"
#include "wire/wire.h"

namespace etrace::recorder {
namespace {
namespace fv = causality::v1;

class Redaction {
public:
	pb::CaptureMetadata metadata(const ArchiveReader& reader) {
		const auto& original = reader.metadata();
		pb::CaptureMetadata meta;
		meta.set_tenant(alias(original.tenant()));
		meta.set_job_id(alias(original.job_id()));
		meta.set_run_id(alias(original.run_id()));
		meta.set_session_id(alias(original.session_id()));
		meta.set_host_id(alias(original.host_id()));
		meta.set_boot_id(alias(original.boot_id()));
		meta.set_process_generation(alias(original.process_generation()));
		meta.set_target_pid(pid(original.target_pid()));
		meta.set_interrupted(original.interrupted());
		meta.set_scope("redacted_regression");
		meta.add_parent_digests(reader.id());
		meta.add_gaps("redacted_unverified");
		meta.add_gaps("source_authority_removed");
		meta.add_gaps("derived_analysis_required");
		if (original.host_id() == "merged" ||
		    std::ranges::find(original.gaps(), "isolated_clock_domains") != original.gaps().end())
			meta.add_gaps("isolated_clock_domains");
		if (original.gaps_size() || original.missing_sources_size())
			meta.add_gaps("parent_incomplete");
		return meta;
	}

	void profiles(ArchiveWriter& out, const ArchiveReader& reader) {
		for (const auto& frame : reader.index().frames()) {
			if (frame.kind() != pb::BATCH && frame.kind() != pb::OPEN_WAIT_SNAPSHOT)
				continue;
			const auto raw = reader.read(frame.ordinal());
			const bool open = frame.kind() == pb::OPEN_WAIT_SNAPSHOT;
			v1::Batch source;
			pb::OpenWaitSnapshot snapshot;
			if (open) {
				pb::OpenWaitSnapshot prior;
				validation::parse(prior, raw);
				validation::parse(source, prior.batch());
				snapshot.set_open_wait(true);
				snapshot.set_lower_bound_ns(prior.lower_bound_ns());
			} else {
				validation::parse(source, raw);
			}
			auto b = wire::from_proto(source);
			b.id = alias(b.id);
			b.resource = model::Resource{alias(b.resource.node), alias(b.resource.agent_id)};
			b.evidence_job = out.metadata().job_id();
			b.evidence_tenant = out.metadata().tenant();
			if (!b.original_batch_id.empty()) {
				b.original_batch_id = alias(b.original_batch_id);
				b.id = b.original_batch_id + "/" + std::to_string(frame.ordinal());
			}
			for (auto& sample : b.offcpu)
				scrub(sample);
			for (size_t i = 0; i < b.events.size(); ++i) {
				auto& event = b.events[i];
				scrub(event);
				event.trace = {};
				event.gpu.stream = 0;
				if (!event.evidence_id.empty()) {
					const auto updated = model::offcpu_evidence_id(b, b.evidence_job, i);
					validation::limit(evidence_.size() < 262144,
					                  "redaction reference limit exceeded");
					auto [it, inserted] = evidence_.emplace(event.evidence_id, updated);
					validation::check(inserted || it->second == updated,
					                  "ambiguous evidence reference");
					event.evidence_id = updated;
				}
			}
			v1::Batch result;
			wire::to_proto(b, result);
			if (open)
				snapshot.set_batch(result.SerializeAsString());
			out.append(frame.kind(), open ? snapshot.SerializeAsString() : result.SerializeAsString(), b.id,
			           alias(frame.session_id() + "/" + frame.stream_id()));
			++frames_;
		}
	}
	void facts(ArchiveWriter& out, const ArchiveReader& reader) {
		for (const auto& frame : reader.index().frames()) {
			if (frame.kind() != pb::FACT_BATCH)
				continue;
			fv::FactBatch prior, result;
			validation::parse(prior, reader.read(frame.ordinal()));
			result.set_batch_id(alias(prior.batch_id()));
			for (const auto& source : prior.events())
				copy(source, *result.add_events(), out.metadata().job_id());
			out.append(pb::FACT_BATCH, result.SerializeAsString(), result.batch_id(),
			           alias(frame.session_id() + "/" + frame.stream_id()));
			++frames_;
		}
		if (removed_)
			out.metadata().add_gaps("unsupported_facts_redacted");
		validation::check(frames_ != 0, "no raw evidence eligible for redaction");
	}

private:
	const std::string salt_ = random_hex(32);
	uint32_t base_ = (std::random_device{}() & 0x3fffffffU) + 1;
	std::map<uint32_t, uint32_t> pids_;
	std::map<std::string, std::string> threads_;
	std::map<std::string, std::string> evidence_;
	size_t frames_ = 0;
	bool removed_ = false;

	std::string alias(const std::string& value) const {
		return value.empty() ? "" : sha256_hex(salt_ + value).substr(0, 32);
	}
	uint32_t pid(uint32_t id) {
		if (!id)
			return 0;
		validation::limit(pids_.size() < 262144, "redaction process limit exceeded");
		return pids_.emplace(id, base_ + static_cast<uint32_t>(pids_.size())).first->second;
	}
	void scrub(auto& sample) {
		auto task = [&](model::Task& t) {
			auto key = std::to_string(t.pid) + ":" + std::to_string(t.tid);
			t = model::Task{pid(t.pid), pid(t.tid)};
			validation::limit(threads_.size() < 262144, "redaction thread limit exceeded");
			threads_.emplace(std::move(key), std::to_string(t.pid) + ":" + std::to_string(t.tid));
		};
		task(sample.task);
		sample.stack.clear();
		for (auto& hop : sample.chain) {
			task(hop.task);
			hop.trace = {};
			hop.wake_stack.clear();
			hop.wait_stack.clear();
		}
	}
	void event_id(const fv::EventId& source, fv::EventId* target) const {
		target->set_source_instance(alias(source.source_instance()));
		target->set_sequence(source.sequence());
	}
	void identity(const fv::Identity& source, fv::Identity* target) const {
		static constexpr std::string_view allowed[] = {"thread", "process", "mutex",  "lock",  "futex",
		                                               "cpu",    "request", "device", "stream"};
		auto kind = source.kind();
		if (std::ranges::find(allowed, kind) == std::end(allowed))
			kind = alias(kind);
		target->set_kind(kind);
		target->set_scope(alias(source.scope()));
		auto thread = threads_.find(source.opaque_id());
		target->set_opaque_id(kind == "thread" && thread != threads_.end() ? thread->second
		                                                                   : alias(source.opaque_id()));
		target->set_generation(source.generation());
		target->set_partial(source.partial());
	}
	void stamp(const fv::ClockStamp& from, fv::ClockStamp* to) const {
		to->set_domain(from.domain() == "unix" || from.domain() == "legacy_wall_projection"
		                       ? from.domain()
		                       : alias(from.domain()));
		to->set_raw_ns(from.raw_ns());
		if (from.has_normalized_ns())
			to->set_normalized_ns(from.normalized_ns());
		if (from.has_uncertainty_ns())
			to->set_uncertainty_ns(from.uncertainty_ns());
		to->set_calibration_epoch(from.calibration_epoch());
	}
	void copy(const fv::Event& src, fv::Event& dst, const std::string& job) {
		event_id(src.id(), dst.mutable_id());
		dst.set_job_id(job);
		dst.set_host_id(alias(src.host_id()));
		dst.set_schema_version(src.schema_version());
		dst.set_contract_revision(src.contract_revision());
		dst.set_provider(src.provider() == "etrace.offcpu" ? "etrace.offcpu" : "redacted");
		stamp(src.stamp(), dst.mutable_stamp());
		if (src.has_actor())
			identity(src.actor(), dst.mutable_actor());
		for (const auto& id : src.resources())
			identity(id, dst.add_resources());
		for (const auto& before : src.dependencies()) {
			auto* after = dst.add_dependencies();
			after->set_relation(before.relation());
			event_id(before.prerequisite(), after->mutable_prerequisite());
			if (before.has_via_gate())
				event_id(before.via_gate(), after->mutable_via_gate());
			if (before.has_resource())
				identity(before.resource(), after->mutable_resource());
		}
		if (src.has_observation()) {
			auto& observation = *dst.mutable_observation();
			observation.set_kind(src.observation().kind());
			if (src.observation().has_end())
				stamp(src.observation().end(), observation.mutable_end());
			if (auto found = evidence_.find(src.observation().evidence_ref());
			    src.provider() == "etrace.offcpu" && found != evidence_.end())
				observation.set_evidence_ref(found->second);
			else if (!src.observation().evidence_ref().empty())
				removed_ = true;
		} else if (src.has_wait()) {
			auto& wait = *dst.mutable_wait();
			wait.set_wait_id(alias(src.wait().wait_id()));
			wait.set_mode(src.wait().mode());
			wait.set_outcome(src.wait().outcome());
			wait.set_completion_relation(src.wait().completion_relation());
			if (src.wait().has_end())
				stamp(src.wait().end(), wait.mutable_end());
			if (src.wait().has_quorum())
				wait.set_quorum(src.wait().quorum());
			for (const auto& id : src.wait().prerequisites())
				identity(id, wait.add_prerequisites());
		} else if (src.has_transition()) {
			auto& transition = *dst.mutable_transition();
			transition.set_previous(src.transition().previous());
			transition.set_next(src.transition().next());
			transition.set_wait_id(alias(src.transition().wait_id()));
			transition.set_runnable_id(alias(src.transition().runnable_id()));
		} else if (src.has_synchronization()) {
			auto& sync = *dst.mutable_synchronization();
			sync.set_action(src.synchronization().action());
			sync.set_outcome(src.synchronization().outcome());
			sync.set_matched_operation(alias(src.synchronization().matched_operation()));
		} else if (src.has_lifecycle()) {
			auto& lifecycle = *dst.mutable_lifecycle();
			lifecycle.set_action(src.lifecycle().action());
			identity(src.lifecycle().resource(), lifecycle.mutable_resource());
		} else if (src.has_execution()) {
			dst.mutable_execution()->set_kind(src.execution().kind());
			if (src.execution().has_end())
				stamp(src.execution().end(), dst.mutable_execution()->mutable_end());
		} else {
			removed_ = true;
			dst.clear_dependencies();
			dst.clear_actor();
			dst.clear_resources();
			auto* gap = dst.mutable_gap();
			gap->set_first_missing(src.has_gap() ? src.gap().first_missing() : src.id().sequence());
			gap->set_last_missing(src.has_gap() ? src.gap().last_missing() : src.id().sequence());
			gap->set_affected_source(src.has_gap() ? alias(src.gap().affected_source())
			                                       : dst.id().source_instance());
			gap->set_reason("redaction");
		}
	}
};
}  // namespace

std::string redact(const ArchiveReader& reader, const std::filesystem::path& output) {
	Redaction redaction;
	ArchiveWriter out(output, redaction.metadata(reader));
	redaction.profiles(out, reader);
	redaction.facts(out, reader);
	return out.finish();
}
}  // namespace etrace::recorder
