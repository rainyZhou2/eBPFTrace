#include "causality/explanation.h"

#include <algorithm>
#include <map>
#include <set>
#include <utility>

#include "core/causality/facts.h"
#include "platform/digest.h"

namespace etrace::causality {
namespace {

using EdgeGroupKey = std::pair<EventKey, int>;

struct GroupEvidence {
	std::vector<size_t> support;
	std::vector<size_t> conflict;
	bool truncated = false;
};

size_t estimate_explanation_bytes(const v1::DependencyEdge& edge, const EdgeExplanation& row) {
	return edge.ByteSizeLong() + row.claim_id.size() + row.rule_id.size() + row.rule_version.size() +
	       row.predicate.size() + row.decision.size() + row.missing.size() * 16;
}

std::set<EventKey> ref_key_set(const std::vector<v1::EventId>& refs) {
	std::set<EventKey> keys;
	for (const auto& r : refs) {
		keys.insert(key(r));
	}
	return keys;
}

const EdgeExplanation* find_matching_dependency(const EdgeExplanationReport& report, const EventKey& prereq,
                                                const EventKey& dependent, const std::string& predicate) {
	for (const auto& item : report.explanations) {
		if (key(item.prerequisite) == prereq && key(item.dependent) == dependent &&
		    item.predicate == predicate && item.decision == "dependency" && item.grade == v1::SEMANTIC) {
			return &item;
		}
	}
	return nullptr;
}

}  // namespace

EdgeExplanationReport explain_edges(const v1::WindowInput& window, const v1::Diagnosis& diagnosis,
                                    const SolveBudget& budget) {
	EdgeExplanationReport out;
	std::set<EventKey> observed;
	bool ambiguous = false;
	for (const auto& event : window.events()) {
		if (budget.interrupted()) {
			out.truncated = true;
			return out;
		}
		if (event.job_id() != window.job_id() || !valid(event.id()) ||
		    !observed.insert(key(event.id())).second) {
			ambiguous = true;
		}
	}

	const size_t cap = std::min<size_t>(budget.max_ranked_causes, 64);
	out.truncated = static_cast<size_t>(diagnosis.edges_size()) > cap;

	std::map<EdgeGroupKey, GroupEvidence> groups;
	std::set<std::pair<EventKey, EventKey>> conflicting_arcs;
	auto group_of = [](const v1::DependencyEdge& edge) {
		return EdgeGroupKey{key(edge.dependent()), static_cast<int>(edge.relation())};
	};

	for (int i = 0; i < diagnosis.edges_size(); ++i) {
		if (budget.interrupted()) {
			out.truncated = true;
			return out;
		}
		const auto& edge = diagnosis.edges(i);
		if (edge.grade() == v1::CONFLICT) {
			conflicting_arcs.emplace(key(edge.prerequisite()), key(edge.dependent()));
		}
		const auto gk = group_of(edge);
		if (static_cast<size_t>(i) >= cap && !groups.contains(gk)) {
			continue;
		}
		auto& g = groups[gk];
		auto& indices = edge.grade() == v1::CONFLICT ? g.conflict : g.support;
		if (indices.size() < 8) {
			indices.push_back(static_cast<size_t>(i));
		} else {
			g.truncated = true;
		}
	}

	const size_t limit = budget.witness_limit();
	const size_t count = std::min<size_t>(cap, static_cast<size_t>(diagnosis.edges_size()));
	for (size_t i = 0; i < count; ++i) {
		if (budget.interrupted()) {
			out.truncated = true;
			return out;
		}
		const auto& edge = diagnosis.edges(static_cast<int>(i));
		const auto& g = groups.at(group_of(edge));

		EdgeExplanation row;
		row.claim_id = sha256_hex(edge.SerializeAsString());
		row.tenant = window.tenant();
		row.job_id = window.job_id();
		row.revision = window.revision();
		row.predicate = v1::Relation_Name(edge.relation());
		row.prerequisite = edge.prerequisite();
		row.dependent = edge.dependent();
		row.grade = edge.grade();
		row.reason = edge.reason();

		for (size_t idx : g.support) {
			if (idx != i) {
				row.alternatives.push_back(diagnosis.edges(static_cast<int>(idx)).prerequisite());
			}
		}
		for (size_t idx : g.conflict) {
			row.contradicting_refs.push_back(diagnosis.edges(static_cast<int>(idx)).prerequisite());
		}

		bool unresolved = false;
		for (const auto& ref : edge.evidence_refs()) {
			unresolved |= !observed.contains(key(ref));
			row.evidence_refs.push_back(ref);
		}
		if (unresolved) {
			row.missing.push_back("unresolved_edge_evidence");
		}

		const auto from = key(edge.prerequisite());
		const auto to = key(edge.dependent());
		if (conflicting_arcs.contains({from, to}) && std::ranges::none_of(g.conflict, [&](size_t idx) {
			    return key(diagnosis.edges(static_cast<int>(idx)).prerequisite()) == from;
		    })) {
			row.contradicting_refs.push_back(edge.prerequisite());
		}
		if (from == to || !observed.contains(from) || !observed.contains(to)) {
			row.missing.push_back("invalid_dependency_endpoints");
		}
		if (!v1::Relation_IsValid(edge.relation()) || edge.relation() == v1::RELATION_UNSPECIFIED) {
			row.missing.push_back("missing_relation");
		}

		const auto& rule = edge.rule();
		const auto sep = rule.rfind('/');
		row.rule_id = sep == std::string::npos ? rule : rule.substr(0, sep);
		row.rule_version =
		        sep == std::string::npos ? window.solver_policy().rule_version() : rule.substr(sep + 1);
		if (g.truncated) {
			row.missing.push_back("alternative_limit");
		}
		if (row.evidence_refs.empty()) {
			row.missing.push_back("missing_evidence_refs");
		}
		if (rule.empty()) {
			row.missing.push_back("missing_rule");
		}

		const bool disputed = ambiguous || !row.contradicting_refs.empty() ||
		                      diagnosis.coverage().conflicting_ids() > 0 || edge.grade() == v1::CONFLICT;
		row.decision = disputed                                              ? "disputed"
		               : edge.grade() == v1::SEMANTIC && row.missing.empty() ? "dependency"
		                                                                     : "candidate";

		const size_t row_bytes = estimate_explanation_bytes(edge, row);
		if (row_bytes > limit - out.witness_bytes) {
			out.truncated = true;
			break;
		}
		out.witness_bytes += row_bytes;
		out.explanations.push_back(std::move(row));
	}
	return out;
}

FalsifiabilityAudit audit_falsifiability(const v1::WindowInput& baseline_window, const SolveBudget& budget) {
	FalsifiabilityAudit audit;
	const auto baseline_diag = solve(baseline_window, budget);
	const auto baseline_exp = explain_edges(baseline_window, baseline_diag, budget);

	const EdgeExplanation* target_exp = nullptr;
	const auto target_key = key(baseline_window.target());
	for (const auto& item : baseline_exp.explanations) {
		if (item.decision == "dependency" && item.grade == v1::SEMANTIC) {
			if (!target_exp || key(item.dependent) == target_key) {
				target_exp = &item;
				if (key(item.dependent) == target_key) {
					break;
				}
			}
		}
	}
	if (!target_exp) {
		audit.failure_reasons.push_back("missing_baseline_semantic_dependency");
		return audit;
	}

	const auto prereq_key = key(target_exp->prerequisite);
	const auto dep_key = key(target_exp->dependent);
	EventKey proof_key = prereq_key;
	for (const auto& ref : target_exp->evidence_refs) {
		if (key(ref) != dep_key) {
			proof_key = key(ref);
			break;
		}
	}
	const auto baseline_refs = ref_key_set(target_exp->evidence_refs);

	audit.without_proof_window = baseline_window;
	audit.without_proof_window.set_revision(baseline_window.revision() + 1);
	audit.without_proof_window.clear_events();
	const v1::Event* proof_event = nullptr;
	for (const auto& ev : baseline_window.events()) {
		if (key(ev.id()) == proof_key && !proof_event) {
			proof_event = &ev;
			continue;
		}
		*audit.without_proof_window.add_events() = ev;
	}
	if (!proof_event) {
		audit.failure_reasons.push_back("proof_event_not_in_window");
		return audit;
	}

	const auto removed_diag = solve(audit.without_proof_window, budget);
	const auto removed_exp = explain_edges(audit.without_proof_window, removed_diag, budget);
	const auto* same_claim = find_matching_dependency(removed_exp, prereq_key, dep_key, target_exp->predicate);
	if (!same_claim) {
		bool backup_valid = true;
		for (const auto& item : removed_exp.explanations) {
			if (key(item.dependent) == dep_key && item.predicate == target_exp->predicate &&
			    item.decision == "dependency") {
				const auto updated_refs = ref_key_set(item.evidence_refs);
				if (updated_refs.contains(proof_key) || updated_refs == baseline_refs) {
					backup_valid = false;
				}
			}
		}
		audit.proof_removal_verified = backup_valid;
	} else {
		const auto updated_refs = ref_key_set(same_claim->evidence_refs);
		audit.proof_removal_verified = !updated_refs.contains(proof_key) && updated_refs != baseline_refs;
	}
	if (!audit.proof_removal_verified) {
		audit.failure_reasons.push_back("sole_proof_removal_did_not_revoke_claim");
	}

	audit.decoy_window = baseline_window;
	audit.decoy_window.set_revision(baseline_window.revision() + 2);
	auto& decoy = *audit.decoy_window.add_events();
	decoy = *proof_event;
	decoy.mutable_id()->set_source_instance("falsifiability-decoy-source");
	decoy.mutable_id()->set_sequence(1);
	if (decoy.has_actor()) {
		decoy.mutable_actor()->set_opaque_id("decoy-" + decoy.actor().opaque_id());
		decoy.mutable_actor()->set_generation(decoy.actor().generation() + 999);
	}
	for (auto& res : *decoy.mutable_resources()) {
		res.set_opaque_id("decoy-" + res.opaque_id());
		res.set_generation(res.generation() + 999);
	}
	decoy.clear_dependencies();

	const auto decoy_diag = solve(audit.decoy_window, budget);
	const auto decoy_exp = explain_edges(audit.decoy_window, decoy_diag, budget);
	const auto* decoy_claim = find_matching_dependency(decoy_exp, prereq_key, dep_key, target_exp->predicate);
	audit.unrelated_decoy_invariant =
	        decoy_claim != nullptr && ref_key_set(decoy_claim->evidence_refs) == baseline_refs &&
	        decoy_diag.status() == baseline_diag.status() &&
	        decoy_diag.critical_path().duration().lower_ns() == baseline_diag.critical_path().duration().lower_ns();
	if (!audit.unrelated_decoy_invariant) {
		audit.failure_reasons.push_back("unrelated_decoy_altered_verdict");
	}

	audit.conflict_window = baseline_window;
	audit.conflict_window.set_revision(baseline_window.revision() + 3);
	auto& conflict_fact = *audit.conflict_window.add_events();
	conflict_fact = *proof_event;
	const uint64_t shifted_raw =
	        conflict_fact.stamp().raw_ns() + 1 <= static_cast<uint64_t>(baseline_window.end_ns() - 1)
	                ? conflict_fact.stamp().raw_ns() + 1
	                : (conflict_fact.stamp().raw_ns() > 0 ? conflict_fact.stamp().raw_ns() - 1 : 0);
	conflict_fact.mutable_stamp()->set_raw_ns(shifted_raw);
	if (conflict_fact.stamp().has_normalized_ns()) {
		conflict_fact.mutable_stamp()->set_normalized_ns(static_cast<int64_t>(shifted_raw));
	}

	const auto conflict_diag = solve(audit.conflict_window, budget);
	const auto conflict_exp = explain_edges(audit.conflict_window, conflict_diag, budget);
	const bool conflict_retained =
	        conflict_diag.coverage().conflicting_ids() > 0 || conflict_diag.coverage().sources_with_gaps() > 0 ||
	        conflict_diag.evidence_gaps_size() > 0 || conflict_diag.status() != "COMPLETE" ||
	        std::ranges::any_of(conflict_diag.edges(), [](const auto& e) { return e.grade() == v1::CONFLICT; });
	const auto* surviving_claim =
	        find_matching_dependency(conflict_exp, prereq_key, dep_key, target_exp->predicate);
	audit.conflict_quarantine_verified = conflict_retained && surviving_claim == nullptr;
	if (!audit.conflict_quarantine_verified) {
		audit.failure_reasons.push_back("same_generation_conflict_not_quarantined");
	}

	audit.passed =
	        audit.proof_removal_verified && audit.unrelated_decoy_invariant && audit.conflict_quarantine_verified;
	return audit;
}

}  // namespace etrace::causality
