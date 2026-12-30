#include "recorder/regression.h"

#include <algorithm>
#include <map>

#include "causality/solver_policy.h"
#include "causality/v1/shadow.pb.h"
#include "core/causality/facts.h"
#include "platform/digest.h"
#include "recorder/reduction.h"
#include "recorder/validate.h"
#include "report/result.h"
#include "toolkit/replay_service.h"
#include "wire/offcpu_kind.h"
#include "wire/wire.h"

namespace etrace::recorder {
namespace {
namespace fv = causality::v1;
using OwnedKey = std::pair<std::string, uint64_t>;
constexpr size_t max_indexed_events = 200000;

OwnedKey key_for(const fv::EventId& id) {
	return {id.source_instance(), id.sequence()};
}

struct Evidence {
	size_t frame;
	std::string digest;
};

struct Profile {
	Evidence evidence;
	std::string actor;
	uint64_t begin, end;
	std::optional<fv::ObservedInterval::Kind> kind;
};

class Locations {
public:
	void add(const pb::FrameEntry& entry, std::string_view raw, const causality::SolveBudget& budget) {
		if (entry.kind() != pb::FACT_BATCH && entry.kind() != pb::BATCH)
			return;
		validation::limit(raw.size() <= remaining_, "regression evidence byte limit reached");
		remaining_ -= raw.size();
		if (entry.kind() == pb::FACT_BATCH) {
			fv::FactBatch batch;
			validation::parse(batch, raw);
			for (const auto& event : batch.events()) {
				toolkit::checkpoint(budget);
				validation::check(causality::valid(event.id()), "invalid regression event identity");
				const auto signature = evidence(event);
				auto [it, inserted] = facts_.emplace(key_for(event.id()), signature);
				validation::check(inserted || it->second.digest == signature.digest,
				                  "ambiguous regression evidence");
			}
		} else {
			v1::Batch profile;
			validation::parse(profile, raw);
			wire::from_proto(profile);
			hosts_.emplace(frames_.size(), profile.resource().node());
			for (const auto& event : profile.events()) {
				toolkit::checkpoint(budget);
				if (event.evidence_id().empty())
					continue;
				validation::check(event.start_unix_nano() >= 0, "invalid regression wait start");
				const auto& task = event.task();
				Profile wait{evidence(event),
				             std::to_string(task.pid()) + ":" + std::to_string(task.tid()),
				             static_cast<uint64_t>(event.start_unix_nano()),
				             static_cast<uint64_t>(event.end_unix_nano()),
				             wire::offcpu_kind(static_cast<model::OffCPUReason>(event.reason()))};
				auto [it, inserted] = profiles_.emplace(event.evidence_id(), wait);
				validation::check(inserted || it->second.evidence.digest == wait.evidence.digest,
				                  "ambiguous regression profile");
			}
		}
		frames_.push_back(entry);
	}

	bool link(const fv::Event& event, const std::string& path, const std::string& edge,
	          pb::ExplanationIndex& explanation, size_t& remaining) const {
		auto reference = [&](const Evidence& evidence) {
			auto* ref = explanation.add_references();
			const auto& frame = frames_.at(evidence.frame);
			ref->set_frame_offset(frame.offset());
			ref->set_frame_ordinal(frame.ordinal());
			ref->set_batch_id(frame.batch_or_object_id());
			ref->set_path_id(path);
			ref->set_edge_id(edge);
			ref->set_source_instance(event.id().source_instance());
			ref->set_sequence(event.id().sequence());
			const auto size = ref->ByteSizeLong() + 8;
			validation::limit(size <= remaining, "explanation index limit reached");
			remaining -= size;
		};
		auto found = facts_.find(key_for(event.id()));
		if (found != facts_.end()) {
			validation::check(found->second.digest == sha256_hex(event.SerializeAsString()),
			                  "window and fact batch disagree");
			reference(found->second);
		}
		if (!event.observation().evidence_ref().empty()) {
			auto profile = profiles_.find(event.observation().evidence_ref());
			if (profile == profiles_.end())
				return false;
			const auto& wait = profile->second;
			const auto& end = event.observation().end();
			validation::check(wait.kind == event.observation().kind() &&
			                          event.host_id() == hosts_.at(wait.evidence.frame) &&
			                          event.actor().opaque_id() == wait.actor &&
			                          event.stamp().domain() == "unix" && end.domain() == "unix" &&
			                          event.stamp().raw_ns() == wait.begin && end.raw_ns() == wait.end,
			                  "regression profile and observation disagree");
			reference(wait.evidence);
		}
		return found != facts_.end();
	}

private:
	Evidence evidence(const auto& event) const {
		validation::limit(facts_.size() + profiles_.size() < max_indexed_events, "too many regression events");
		return {frames_.size(), sha256_hex(event.SerializeAsString())};
	}
	size_t remaining_ = 128 << 20;
	std::map<OwnedKey, Evidence> facts_;
	std::map<std::string, Profile> profiles_;
	std::map<size_t, std::string> hosts_;
	std::vector<pb::FrameEntry> frames_;
};

bool explain(const fv::WindowInput& window, const fv::Diagnosis& result, const Locations& locations,
             pb::ExplanationIndex& out, const causality::SolveBudget& budget) {
	std::map<causality::EventKey, const fv::Event*> observed;
	for (const auto* list : {&window.events(), &window.lifecycle_context(), &window.sequence_context()}) {
		for (const auto& event : *list) {
			auto [it, added] = observed.emplace(causality::key(event.id()), &event);
			validation::check(added || it->second->SerializeAsString() == event.SerializeAsString(),
			                  "ambiguous regression window");
		}
	}
	bool complete = true;
	auto remaining = std::min<size_t>(budget.max_result_bytes, 8 << 20);
	auto link = [&](const fv::EventId& id, const std::string& path, const std::string& edge = {}) {
		toolkit::checkpoint(budget);
		auto it = observed.find(causality::key(id));
		if (it == observed.end() || !locations.link(*it->second, path, edge, out, remaining))
			complete = false;
	};
	if (window.has_target())
		link(window.target(), "target");
	for (const auto& id : result.critical_path().critical_nodes())
		link(id, "critical");
	for (const auto& branch : result.critical_path().branches()) {
		const auto id = sha256_hex(branch.SerializeAsString());
		for (const auto& member : branch.nodes())
			link(member, id);
	}
	for (const auto& edge : result.edges()) {
		const auto id = sha256_hex(edge.SerializeAsString());
		link(edge.prerequisite(), "prerequisite", id);
		link(edge.dependent(), "dependent", id);
		for (const auto& evidence : edge.evidence_refs())
			link(evidence, "proof", id);
	}
	for (const auto& aggregate : result.aggregate_nodes())
		for (const auto& member : aggregate.members())
			link(member.evidence(), aggregate.aggregate_id());
	for (const auto& evidence : result.evidence_refs())
		link(evidence, "evidence");
	return complete;
}

void reproduce(ArchiveWriter& out, const pb::FrameEntry& frame, const std::string& bytes, const Locations& locations,
               const causality::SolveBudget& budget, const pb::ReplayReceipt::Derivation* lineage = nullptr) {
	const bool impact = frame.kind() == pb::IMPACT_REPLAY;
	fv::ImpactReplay envelope;
	if (impact)
		validation::parse(envelope, bytes);
	else
		validation::parse(*envelope.mutable_window(), bytes);
	const auto& input = envelope.window();
	auto diagnosis = toolkit::replay(input, {budget, impact ? &envelope.filter() : nullptr});
	validation::check(diagnosis.status() != "FAILED", "regression replay failed");
	validation::limit(diagnosis.ByteSizeLong() <= budget.max_result_bytes, "regression result exceeds budget");
	const auto& id = frame.batch_or_object_id();
	pb::ExplanationIndex index;
	index.set_window_id(id);
	const bool complete = explain(input, diagnosis, locations, index, budget);
	if (!complete)
		out.metadata().add_gaps("regression_missing_raw_reference");
	auto result = report::project(input, diagnosis, impact ? input.SerializeAsString() : bytes, impact, budget);
	if (impact)
		result["filter"] = report::Json::parse(toolkit::proto_json(envelope.filter()));
	for (const auto* field : {"unknown_reasons", "evidence_refs", "root_candidates", "wait_cycles"}) {
		auto& values = result.at("diagnosis").at(field);
		std::sort(values.begin(), values.end());
	}
	auto normalized = result.dump();
	validation::limit(normalized.size() <= budget.max_result_bytes, "normalized result exceeds budget");
	pb::ReplayReceipt receipt;
	if (lineage)
		*receipt.mutable_derivation() = *lineage;
	receipt.set_window_id(id);
	receipt.set_algorithm_build(std::string(causality::kSolverAlgorithm) + "/" + causality::kExecutionRules);
	receipt.set_policy_digest(input.manifest().policy_digest());
	receipt.set_view_version("etrace.result/v1");
	receipt.set_claimed_scope("unverified_input");
	receipt.set_solve_status(result.at("status").get<std::string>());
	receipt.set_normalized_result_digest(sha256_hex(normalized));
	out.append(pb::DIAGNOSIS, diagnosis.SerializeAsString(), id, "recomputed");
	out.append(pb::EXPLANATION_INDEX, index.SerializeAsString(), id, "explanation");
	out.append(pb::REPLAY_RECEIPT, receipt.SerializeAsString(), id, "replay");
}

bool filter_batch(pb::FrameEntry& frame, std::string& bytes, const Reduction& reduction) {
	fv::FactBatch batch;
	validation::parse(batch, bytes);
	const auto& removed = reduction.removed;
	const auto& trigger = batch.trigger();
	validation::check(!removed.contains(key_for(trigger.target())) &&
	                          std::ranges::none_of(trigger.samples(),
	                                               [&](const auto& id) { return removed.contains(key_for(id)); }),
	                  "deletion would invalidate capture trigger");
	auto& events = *batch.mutable_events();
	auto end = std::remove_if(events.begin(), events.end(), [&](const auto& event) {
		auto it = removed.find(key_for(event.id()));
		if (it == removed.end())
			return false;
		validation::check(it->second == sha256_hex(event.SerializeAsString()),
		                  "removed fact conflicts with window");
		return true;
	});
	if (end == events.end())
		return true;
	events.erase(end, events.end());
	if (events.empty() && !batch.has_trigger())
		return false;
	batch.set_batch_id(sha256_hex(batch.SerializeAsString()));
	frame.set_batch_or_object_id(batch.batch_id());
	frame.clear_first_seq();
	frame.clear_last_seq();
	frame.clear_event_begin_ns();
	frame.clear_event_end_ns();
	frame.set_index_quality("derived");
	bytes = batch.SerializeAsString();
	return true;
}
}  // namespace

DerivedArchive derive_regression(const ArchiveReader& reader, const std::filesystem::path& output,
                                 const Derivation& options, const causality::SolveBudget& budget) {
	auto reduction = reduce_window(reader, options, budget);
	auto metadata = reader.metadata();
	metadata.clear_archive_uuid();
	metadata.add_parent_digests(reader.id());
	if (!reduction.removed.empty())
		metadata.add_gaps(options.remove ? "regression_evidence_removed" : "regression_evidence_reduced");
	ArchiveWriter out(output, std::move(metadata), {}, [&](uint64_t) { toolkit::checkpoint(budget); });
	Locations locations;
	for (auto frame : reader.index().frames()) {
		toolkit::checkpoint(budget);
		if (frame.kind() == pb::CAPTURE_METADATA || frame.kind() == pb::DIAGNOSIS ||
		    frame.kind() == pb::EXPLANATION_INDEX || frame.kind() == pb::REPLAY_RECEIPT ||
		    frame.kind() == pb::WINDOW_INPUT || frame.kind() == pb::IMPACT_REPLAY)
			continue;
		if (frame.kind() == pb::MERGE_PROVENANCE)
			throw toolkit::Unsupported("cannot derive a local regression from a merged archive");
		auto raw = reader.read(frame.ordinal());
		if (frame.kind() == pb::FACT_BATCH && !reduction.removed.empty() &&
		    !filter_batch(frame, raw, reduction))
			continue;
		out.append(frame, raw);
		locations.add(out.last_entry(), raw, budget);
	}
	const auto bytes = reduction.input.SerializeAsString();
	out.append(pb::WINDOW_INPUT, bytes, sha256_hex(bytes));
	reproduce(out, out.last_entry(), bytes, locations, budget, &reduction.lineage);
	return {out.finish(), std::move(reduction.lineage)};
}

std::string regression(const ArchiveReader& reader, const std::filesystem::path& output,
                       const causality::SolveBudget& budget) {
	toolkit::checkpoint(budget);
	auto metadata = reader.metadata();
	validation::check(!metadata.window_ids().empty(), "regression requires sealed windows");
	metadata.clear_archive_uuid();
	metadata.add_parent_digests(reader.id());
	ArchiveWriter out(output, std::move(metadata), {}, [&](uint64_t) { toolkit::checkpoint(budget); });
	Locations locations;
	for (const auto& entry : reader.index().frames()) {
		toolkit::checkpoint(budget);
		if (entry.kind() == pb::CAPTURE_METADATA || entry.kind() == pb::DIAGNOSIS ||
		    entry.kind() == pb::EXPLANATION_INDEX || entry.kind() == pb::REPLAY_RECEIPT)
			continue;
		auto raw = reader.read(entry.ordinal());
		if (entry.kind() == pb::MERGE_PROVENANCE) {
			pb::MergeProvenance merge;
			validation::parse(merge, raw);
			merge.add_parent_digests(reader.id());
			raw = merge.SerializeAsString();
		}
		out.append(entry, raw);
		locations.add(out.last_entry(), raw, budget);
	}
	for (const auto& entry : reader.index().frames()) {
		if (entry.kind() == pb::WINDOW_INPUT || entry.kind() == pb::IMPACT_REPLAY)
			reproduce(out, entry, reader.read(entry.ordinal()), locations, budget);
	}
	return out.finish();
}
}  // namespace etrace::recorder
