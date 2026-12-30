#include "recorder/reduction.h"

#include <algorithm>
#include <numeric>
#include <set>

#include "causality/manifest.h"
#include "causality/solver_policy.h"
#include "core/causality/facts.h"
#include "platform/digest.h"
#include "recorder/validate.h"
#include "toolkit/replay_service.h"

namespace etrace::recorder {
namespace {
namespace fv = causality::v1;
using causality::key;
using causality::SolveBudget;
using validation::check;
using validation::limit;

// Group explicit references and shared actors/resources before attempting a deletion.
// Index zero contains the diagnosis, lifecycle and all non-removable evidence.
class Groups {
public:
	explicit Groups(size_t count) : parents_(count + 1) { std::iota(parents_.begin(), parents_.end(), size_t{0}); }

	size_t root(size_t i) {
		while (i != parents_[i]) {
			parents_[i] = parents_[parents_[i]];
			i = parents_[i];
		}
		return i;
	}

	void include(const google::protobuf::Message& message, size_t group = 0) {
		const auto* descriptor = message.GetDescriptor();
		if (descriptor == fv::EventId::descriptor()) {
			connect(events_, key(static_cast<const fv::EventId&>(message)), group);
			return;
		}
		if (descriptor == fv::Identity::descriptor()) {
			connect(resources_, key(static_cast<const fv::Identity&>(message)), group);
			return;
		}
		const auto* reflection = message.GetReflection();
		std::vector<const google::protobuf::FieldDescriptor*> fields;
		reflection->ListFields(message, &fields);
		for (const auto* field : fields) {
			if (field->cpp_type() != google::protobuf::FieldDescriptor::CPPTYPE_MESSAGE)
				continue;
			if (field->is_repeated()) {
				const int count = reflection->FieldSize(message, field);
				for (int i = 0; i < count; ++i)
					include(reflection->GetRepeatedMessage(message, field, i), group);
			} else {
				include(reflection->GetMessage(message, field), group);
			}
		}
	}

private:
	void connect(auto& index, const auto& ref, size_t group) {
		auto [it, inserted] = index.try_emplace(ref, group);
		if (!inserted) {
			auto a = root(group), b = root(it->second);
			parents_[std::max(a, b)] = std::min(a, b);
		}
	}
	std::vector<size_t> parents_;
	std::map<causality::EventKey, size_t> events_;
	std::map<causality::ResourceKey, size_t> resources_;
};

using Ids = std::set<causality::EventKey>;

std::vector<Ids> removable_groups(const fv::WindowInput& input, const fv::Diagnosis& baseline,
                                  const SolveBudget& budget) {
	Groups groups(input.events_size());
	groups.include(baseline);
	groups.include(input.target());
	for (const auto* list : {&input.lifecycle_context(), &input.sequence_context()})
		for (const auto& event : *list)
			groups.include(event);
	std::set<std::string_view> covered;
	for (const auto& event : input.events()) {
		if (event.has_coverage_manifest())
			covered.insert(event.coverage_manifest().source());
		if (event.has_gap())
			covered.insert(event.gap().affected_source());
	}
	size_t i = 0;
	for (const auto& event : input.events()) {
		toolkit::checkpoint(budget);
		++i;
		const bool eligible = (event.has_execution() ||
		                       (event.has_observation() && event.observation().evidence_ref().empty())) &&
		                      !covered.contains(event.id().source_instance()) && causality::end(event);
		groups.include(event, eligible ? i : 0);
	}
	std::map<size_t, size_t> buckets;
	std::vector<Ids> candidates;
	i = 0;
	for (const auto& event : input.events()) {
		if (auto group = groups.root(++i)) {
			auto [it, added] = buckets.try_emplace(group, candidates.size());
			if (added)
				candidates.emplace_back();
			candidates[it->second].insert(key(event.id()));
		}
	}
	return candidates;
}

fv::WindowInput without(const fv::WindowInput& source, const Ids& ids) {
	auto result = source;
	auto& events = *result.mutable_events();
	events.erase(std::remove_if(events.begin(), events.end(),
	                            [&](const auto& event) { return ids.contains(key(event.id())); }),
	             events.end());
	causality::seal_snapshot(result, source.manifest().cutoff_ns());
	return result;
}

std::string conclusion(fv::Diagnosis result) {
	result.clear_graph_revision();
	result.mutable_coverage()->clear_accepted_events();
	return result.SerializeAsString();
}

Ids minimize(fv::WindowInput& derived, const fv::WindowInput& original, const fv::Diagnosis& baseline,
             const SolveBudget& budget) {
	auto candidates = removable_groups(original, baseline, budget);
	auto expected = conclusion(baseline);
	Ids removed;
	// A full pass first, then bounded subdivision if e.g. a sequence hole changes coverage.
	std::vector<std::pair<size_t, size_t>> pending;
	if (!candidates.empty())
		pending.emplace_back(0, candidates.size());
	constexpr size_t max_trials = 16;
	for (size_t attempt = 0; !pending.empty() && attempt < max_trials; ++attempt) {
		toolkit::checkpoint(budget);
		auto [begin, end] = pending.back();
		pending.pop_back();
		Ids group;
		for (size_t i = begin; i < end; ++i)
			group.insert(candidates[i].begin(), candidates[i].end());
		auto trial = without(derived, group);
		if (conclusion(toolkit::replay(trial, {budget})) == expected) {
			derived.Swap(&trial);
			removed.insert(group.begin(), group.end());
		} else if (end - begin > 1) {
			auto mid = begin + (end - begin) / 2;
			pending.emplace_back(mid, end);
			pending.emplace_back(begin, mid);
		}
	}
	return removed;
}

void verify_downgrade(const fv::Diagnosis& before, const fv::Diagnosis& after, const fv::EventId& removed) {
	using Binding = std::pair<causality::EventKey, fv::Relation>;
	std::set<Binding> affected;
	for (const auto& edge : before.edges()) {
		if (edge.grade() == fv::SEMANTIC && key(edge.dependent()) != key(removed) &&
		    std::ranges::any_of(edge.evidence_refs(),
		                        [&](const auto& ref) { return key(ref) == key(removed); }))
			affected.emplace(key(edge.dependent()), edge.relation());
	}
	check(!affected.empty(), "removed event is not proof of a confirmed dependency");
	check(after.status() == "PARTIAL" && !after.truncated(),
	      "missing proof did not produce a verifiable partial diagnosis");
	for (const auto& edge : after.edges())
		check(edge.grade() != fv::SEMANTIC || !affected.contains({key(edge.dependent()), edge.relation()}),
		      "dependency still confirmed after evidence removal");
}

}  // namespace

SealedWindow sealed_window(const ArchiveReader& reader, std::optional<uint32_t> index, const SolveBudget& budget) {
	toolkit::checkpoint(budget);
	if (!reader.unknown_kinds().empty())
		throw toolkit::Unsupported("unknown archive frames prevent regression derivation");
	if (!index && reader.metadata().window_ids_size() > 1)
		throw toolkit::InvalidInput("select a single regression window using --window");
	uint32_t position = 0;
	for (const auto& frame : reader.index().frames()) {
		if (frame.kind() != pb::WINDOW_INPUT && frame.kind() != pb::IMPACT_REPLAY)
			continue;
		if (position++ != index.value_or(0))
			continue;
		if (frame.kind() != pb::WINDOW_INPUT)
			throw toolkit::Unsupported("regression derivation requires an execution window");
		limit(frame.raw_len() <= budget.max_input_bytes, "regression window exceeds budget");
		auto bytes = reader.read(frame.ordinal());
		SealedWindow sealed;
		validation::parse(sealed.input, bytes);
		const auto& input = sealed.input;
		check(input.has_manifest() && input.has_solver_policy() && causality::verify_manifest(input) &&
		              input.revision() && causality::valid(input.target()),
		      "invalid regression parent");
		sealed.digest = sha256_hex(bytes);
		sealed.id = frame.batch_or_object_id();
		return sealed;
	}
	throw toolkit::InvalidInput("missing sealed regression window");
}

Reduction reduce_window(const ArchiveReader& reader, const Derivation& options, const SolveBudget& budget) {
	auto parent = sealed_window(reader, options.window, budget);
	const auto& input = parent.input;
	check(input.revision() != UINT64_MAX, "regression revision exhausted");
	check(std::ranges::any_of(
	              input.events(),
	              [&](const auto& e) { return key(e.id()) == key(input.target()) && causality::valid(e); }),
	      "regression target unavailable");
	Reduction result;
	auto& record = result.lineage;
	record.set_parent_archive_id(reader.id());
	record.set_parent_window_digest(parent.digest);
	record.set_parent_revision(input.revision());
	record.set_parent_rules(input.solver_policy().rule_version());
	result.input = input;
	result.input.set_revision(input.revision() + 1);
	if (!options.rules.empty()) {
		check(!options.remove && !options.reason.empty() && options.reason.size() <= 512 &&
		              options.reason.find_first_not_of(" \t\n\r") != std::string::npos,
		      "rule reanalysis needs a bounded reason");
		if (options.rules != causality::kExecutionRules)
			throw toolkit::Unsupported("requested execution rules unavailable");
		record.set_operation("rule_reanalysis");
		record.set_reason(options.reason);
		auto& policy = *result.input.mutable_solver_policy();
		policy.set_rule_version(options.rules);
		policy.set_algorithm_version(causality::kSolverAlgorithm);
		causality::seal_snapshot(result.input, input.manifest().cutoff_ns());
		check(toolkit::replay(result.input, {budget}).status() != "FAILED", "rule reanalysis failed");
		return result;
	}
	check(options.reason.empty(), "a rule change reason requires --rules");
	const auto baseline = toolkit::replay(input, {budget});
	const auto& coverage = baseline.coverage();
	check(baseline.status() != "FAILED" && !baseline.truncated() && !coverage.rejected_events() &&
	              !coverage.conflicting_ids() && !coverage.duplicate_events(),
	      "incomplete or ambiguous regression window");
	if (input.has_stage_read())
		throw toolkit::Unsupported("cannot reduce an indexed stage read");
	Ids removed;
	if (options.remove) {
		const auto& id = *options.remove;
		check(causality::valid(id) && key(id) != key(input.target()),
		      "cannot remove the regression target or an invalid event");
		for (const auto* context : {&input.lifecycle_context(), &input.sequence_context()})
			check(std::ranges::none_of(*context, [&](const auto& e) { return key(e.id()) == key(id); }),
			      "cannot remove contextual evidence");
		record.set_operation("remove_evidence");
		record.set_reason("verify_dependency_downgrade");
		record.set_removed_source(id.source_instance());
		record.set_removed_sequence(id.sequence());
		removed.insert(key(id));
		result.input = without(result.input, removed);
		check(result.input.events_size() + 1 == input.events_size(), "missing or ambiguous proof event");
		verify_downgrade(baseline, toolkit::replay(result.input, {budget}), id);
	} else {
		record.set_operation("minimize");
		record.set_reason("preserve_diagnosis");
		removed = minimize(result.input, input, baseline, budget);
	}
	for (const auto& e : input.events())
		if (removed.contains(key(e.id()))) {
			check(e.observation().evidence_ref().empty(),
			      "cannot remove profile-backed evidence independently");
			result.removed.emplace(std::make_pair(e.id().source_instance(), e.id().sequence()),
			                       sha256_hex(e.SerializeAsString()));
		}
	record.set_removed_events(result.removed.size());
	return result;
}
}  // namespace etrace::recorder
