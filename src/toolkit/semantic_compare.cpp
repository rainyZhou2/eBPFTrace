#include "toolkit/semantic_compare.h"

#include <algorithm>
#include <format>
#include <map>
#include <set>
#include <tuple>
#include <vector>

namespace etrace::toolkit {
namespace {
namespace v1 = causality::v1;

std::string event_id_str(const v1::EventId& id) {
	return std::format("{}:{}", id.source_instance(), id.sequence());
}

std::string node_ref_str(const v1::NodeRef& ref) {
	if (ref.has_event())
		return "ev:" + event_id_str(ref.event());
	return "agg:" + ref.aggregate_id();
}

int grade_strength(v1::EvidenceGrade g) {
	switch (g) {
		case v1::SEMANTIC:
			return 3;
		case v1::OBSERVED:
			return 2;
		case v1::INFERRED:
			return 1;
		case v1::UNKNOWN_EVIDENCE:
		case v1::EVIDENCE_GRADE_UNSPECIFIED:
		case v1::CONFLICT:
		default:
			return 0;
	}
}

int claim_level_rank(std::string_view level) {
	if (level == "L3")
		return 3;
	if (level == "L2")
		return 2;
	if (level == "L1")
		return 1;
	if (level == "L0")
		return 0;
	return -1;
}

std::vector<std::string> canonical_edges(const v1::Diagnosis& d) {
	std::vector<std::string> out;
	out.reserve(static_cast<size_t>(d.edges_size()));
	for (const auto& edge : d.edges()) {
		std::vector<std::string> refs;
		refs.reserve(static_cast<size_t>(edge.evidence_refs_size()));
		for (const auto& r : edge.evidence_refs())
			refs.push_back(event_id_str(r));
		std::ranges::sort(refs);
		std::string joined;
		for (const auto& r : refs) {
			joined += r;
			joined.push_back(',');
		}
		out.push_back(std::format("{}->{}|rel={}|grade={}|rule={}|refs={}", event_id_str(edge.prerequisite()),
		                          event_id_str(edge.dependent()), static_cast<int>(edge.relation()),
		                          static_cast<int>(edge.grade()), edge.rule(), joined));
	}
	std::ranges::sort(out);
	return out;
}

std::vector<std::string> canonical_branches(const v1::CriticalPath& cp) {
	std::vector<std::string> out;
	out.reserve(static_cast<size_t>(cp.branches_size()));
	for (const auto& branch : cp.branches()) {
		std::string repr;
		for (const auto& n : branch.nodes()) {
			repr += event_id_str(n);
			repr.push_back(';');
		}
		repr.push_back('|');
		for (const auto& r : branch.node_refs()) {
			repr += node_ref_str(r);
			repr.push_back(';');
		}
		out.push_back(std::move(repr));
	}
	std::ranges::sort(out);
	return out;
}

SemanticComparisonResult fail(SemanticLayer layer, bool blocking, std::string path, std::string msg) {
	return {
	        .equivalent = false,
	        .release_blocking = blocking,
	        .layer = layer,
	        .field_path = std::move(path),
	        .summary = std::move(msg),
	};
}

}  // namespace

SemanticComparisonResult compare_diagnosis_semantics(const v1::Diagnosis& baseline, const v1::Diagnosis& candidate) {
	if (baseline.tenant() != candidate.tenant() || baseline.job_id() != candidate.job_id() ||
	    event_id_str(baseline.target()) != event_id_str(candidate.target())) {
		return fail(SemanticLayer::data, true, "$.target", "target or scope mismatch");
	}
	if (baseline.manifest().policy_digest() != candidate.manifest().policy_digest() ||
	    baseline.manifest().coverage_digest() != candidate.manifest().coverage_digest() ||
	    baseline.manifest().membership_digest() != candidate.manifest().membership_digest() ||
	    baseline.manifest().clock_digest() != candidate.manifest().clock_digest() ||
	    baseline.manifest().topology_digest() != candidate.manifest().topology_digest() ||
	    baseline.manifest().fact_count() != candidate.manifest().fact_count()) {
		return fail(SemanticLayer::data, true, "$.manifest", "sealed input manifest mismatch");
	}
	if (baseline.edges_size() != candidate.edges_size()) {
		return fail(SemanticLayer::data, true, "$.edges.length", "edge multiplicity changed");
	}

	if (baseline.status() != candidate.status()) {
		const bool upgraded = (baseline.status() == "PARTIAL" && candidate.status() == "COMPLETE");
		return fail(SemanticLayer::judgment, upgraded, "$.status", "completeness status diverged");
	}

	std::map<std::tuple<std::string, std::string, int, std::string>, int> base_max_grade;
	for (const auto& e : baseline.edges()) {
		auto key = std::tuple{event_id_str(e.prerequisite()), event_id_str(e.dependent()),
		                      static_cast<int>(e.relation()), e.rule()};
		base_max_grade[key] = std::max(base_max_grade[key], grade_strength(e.grade()));
	}
	for (const auto& e : candidate.edges()) {
		auto key = std::tuple{event_id_str(e.prerequisite()), event_id_str(e.dependent()),
		                      static_cast<int>(e.relation()), e.rule()};
		const auto it = base_max_grade.find(key);
		if (it == base_max_grade.end() || grade_strength(e.grade()) > it->second) {
			return fail(SemanticLayer::judgment, true, "$.edges.grade",
			            "candidate introduced or inflated edge evidence grade");
		}
	}
	if (canonical_edges(baseline) != canonical_edges(candidate)) {
		return fail(SemanticLayer::judgment, true, "$.edges", "canonical edge multiset diverged");
	}

	std::vector<std::string> base_roots, cand_roots;
	for (const auto& r : baseline.root_candidates())
		base_roots.push_back(event_id_str(r));
	for (const auto& r : candidate.root_candidates())
		cand_roots.push_back(event_id_str(r));
	std::ranges::sort(base_roots);
	std::ranges::sort(cand_roots);
	if (base_roots != cand_roots) {
		return fail(SemanticLayer::judgment, true, "$.root_candidates", "root candidate multiset diverged");
	}

	const auto& bcp = baseline.critical_path();
	const auto& ccp = candidate.critical_path();
	if (bcp.has_duration() != ccp.has_duration() ||
	    (bcp.has_duration() &&
	     (bcp.duration().lower_ns() != ccp.duration().lower_ns() ||
	      bcp.duration().has_upper_ns() != ccp.duration().has_upper_ns() ||
	      (bcp.duration().has_upper_ns() && bcp.duration().upper_ns() != ccp.duration().upper_ns())))) {
		return fail(SemanticLayer::path, true, "$.critical_path.duration", "critical path bounds diverged");
	}
	if (ccp.has_duration() && ccp.duration().has_upper_ns() &&
	    ccp.duration().upper_ns() < ccp.duration().lower_ns()) {
		return fail(SemanticLayer::path, true, "$.critical_path.duration", "inverted duration bounds");
	}
	if (canonical_branches(bcp) != canonical_branches(ccp)) {
		return fail(SemanticLayer::path, true, "$.critical_path.branches",
		            "tied critical path branches diverged");
	}

	auto check_optional_metric = [&](bool b_has, uint64_t b_val, bool c_has, uint64_t c_val,
	                                 const char* path) -> std::optional<SemanticComparisonResult> {
		if (!b_has && c_has)
			return fail(SemanticLayer::metrics, true, path, "null metric turned into concrete value");
		if (b_has != c_has || (b_has && b_val != c_val))
			return fail(SemanticLayer::metrics, true, path, "metric presence or value diverged");
		return std::nullopt;
	};

	if (auto err = check_optional_metric(baseline.has_thread_blocked_ns(), baseline.thread_blocked_ns(),
	                                     candidate.has_thread_blocked_ns(), candidate.thread_blocked_ns(),
	                                     "$.thread_blocked_ns"))
		return *err;
	if (auto err = check_optional_metric(baseline.has_critical_path_delay_ns(), baseline.critical_path_delay_ns(),
	                                     candidate.has_critical_path_delay_ns(), candidate.critical_path_delay_ns(),
	                                     "$.critical_path_delay_ns"))
		return *err;
	if (auto err = check_optional_metric(baseline.has_peer_gpu_impact_ns(), baseline.peer_gpu_impact_ns(),
	                                     candidate.has_peer_gpu_impact_ns(), candidate.peer_gpu_impact_ns(),
	                                     "$.peer_gpu_impact_ns"))
		return *err;
	if (auto err =
	            check_optional_metric(baseline.has_peer_gpu_impact_upper_ns(), baseline.peer_gpu_impact_upper_ns(),
	                                  candidate.has_peer_gpu_impact_upper_ns(),
	                                  candidate.peer_gpu_impact_upper_ns(), "$.peer_gpu_impact_upper_ns"))
		return *err;
	if (auto err =
	            check_optional_metric(baseline.has_peer_partition_impact_ns(), baseline.peer_partition_impact_ns(),
	                                  candidate.has_peer_partition_impact_ns(),
	                                  candidate.peer_partition_impact_ns(), "$.peer_partition_impact_ns"))
		return *err;
	if (auto err = check_optional_metric(
	            baseline.has_peer_partition_impact_upper_ns(), baseline.peer_partition_impact_upper_ns(),
	            candidate.has_peer_partition_impact_upper_ns(), candidate.peer_partition_impact_upper_ns(),
	            "$.peer_partition_impact_upper_ns"))
		return *err;

	std::map<std::string, std::string> base_claims, cand_claims;
	for (const auto& c : baseline.claims())
		base_claims.emplace(c.claim_id(), c.level());
	for (const auto& c : candidate.claims())
		cand_claims.emplace(c.claim_id(), c.level());
	if (base_claims != cand_claims) {
		return fail(SemanticLayer::metrics, true, "$.claims", "claim levels diverged");
	}

	return {};
}

SemanticComparisonResult verify_restricted_projection(const v1::Diagnosis& full_view,
                                                      const v1::Diagnosis& restricted_view) {
	if (restricted_view.status() == "COMPLETE" && full_view.status() != "COMPLETE") {
		return fail(SemanticLayer::judgment, true, "$.status", "restricted projection upgraded completeness");
	}

	std::set<std::string> allowed_refs;
	for (const auto& r : full_view.evidence_refs())
		allowed_refs.insert(event_id_str(r));
	for (const auto& e : full_view.edges()) {
		for (const auto& r : e.evidence_refs())
			allowed_refs.insert(event_id_str(r));
	}
	for (const auto& r : restricted_view.evidence_refs()) {
		if (!allowed_refs.contains(event_id_str(r))) {
			return fail(SemanticLayer::data, true, "$.evidence_refs",
			            "restricted projection leaked unauthorized evidence reference");
		}
	}

	std::map<std::string, int> full_claim_ranks;
	for (const auto& c : full_view.claims())
		full_claim_ranks.emplace(c.claim_id(), claim_level_rank(c.level()));
	for (const auto& c : restricted_view.claims()) {
		const auto it = full_claim_ranks.find(c.claim_id());
		if (it == full_claim_ranks.end() || claim_level_rank(c.level()) > it->second) {
			return fail(SemanticLayer::metrics, true, "$.claims",
			            "restricted projection escalated or fabricated claim level");
		}
	}

	if ((!full_view.has_peer_gpu_impact_ns() && restricted_view.has_peer_gpu_impact_ns()) ||
	    (!full_view.has_peer_partition_impact_ns() && restricted_view.has_peer_partition_impact_ns())) {
		return fail(SemanticLayer::metrics, true, "$.peer_impact",
		            "restricted projection materialized unverified device metric");
	}

	return {};
}

}  // namespace etrace::toolkit
