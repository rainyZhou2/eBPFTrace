#include "report/result.h"

#include <algorithm>

#include <map>
#include <set>
#include "core/causality/facts.h"
#include "platform/digest.h"
#include "toolkit/replay_service.h"

namespace etrace::report {
namespace {
namespace f = causality::v1;
using Group = std::pair<causality::EventKey, int>;
struct Evidence {
	std::vector<size_t> support, conflict;
	bool truncated = false;
};
Json reference(const f::EventId& id) {
	return {{"source_instance", id.source_instance()}, {"sequence", std::to_string(id.sequence())}};
}
}  // namespace
void explain(Json& result, const f::WindowInput& window, const f::Diagnosis& d, const causality::SolveBudget& budget) {
	WitnessOutput output(window, d, budget);
	explain(result, window, d, budget, output);
}

void explain(Json& result, const f::WindowInput& window, const f::Diagnosis& d, const causality::SolveBudget& budget,
             WitnessOutput& output) {
	Json explanations = Json::array();
	bool truncated = false;
	auto scope = Json{{"tenant", window.tenant()},
	                  {"job_id", window.job_id()},
	                  {"revision", std::to_string(window.revision())}};
	for (auto& observation : result["observations"]) {
		if (observation["duration_ns"].is_null())
			continue;
		auto id = sha256_hex(window.target().SerializeAsString());
		if (!output.append(explanations, {{"claim_id", id},
		                                  {"scope", scope},
		                                  {"rule_id", "interval"},
		                                  {"rule_version", "1"},
		                                  {"predicate", observation["type"]},
		                                  {"prerequisite", nullptr},
		                                  {"dependent", result.at("target")},
		                                  {"evidence_refs", Json::array({result.at("target")})},
		                                  {"alternatives", Json::array()},
		                                  {"contradicting_refs", Json::array()},
		                                  {"missing", Json::array()},
		                                  {"grade", "OBSERVED"},
		                                  {"decision", "interval_only"}})) {
			truncated = true;
			break;
		}
	}
	std::map<Group, Evidence> groups;
	std::set<std::pair<causality::EventKey, causality::EventKey>> conflicting_arcs;
	std::set<causality::EventKey> observed;
	bool ambiguous = false;
	for (const auto& event : window.events()) {
		toolkit::checkpoint(budget);
		if (event.job_id() != window.job_id() || !causality::valid(event.id()) ||
		    !observed.insert(causality::key(event.id())).second)
			ambiguous = true;
	}
	const auto cap = std::min<size_t>(budget.max_ranked_causes, 64);
	truncated |= static_cast<size_t>(d.edges_size()) > cap;
	auto group = [](const f::DependencyEdge& edge) {
		return Group{causality::key(edge.dependent()), edge.relation()};
	};
	for (int i = 0; i < d.edges_size(); ++i) {
		toolkit::checkpoint(budget);
		const auto& edge = d.edges(i);
		if (edge.grade() == f::CONFLICT)
			conflicting_arcs.emplace(causality::key(edge.prerequisite()), causality::key(edge.dependent()));
		auto key = group(edge);
		if (static_cast<size_t>(i) >= cap && !groups.contains(key))
			continue;
		auto& g = groups[key];
		auto& indices = edge.grade() == f::CONFLICT ? g.conflict : g.support;
		if (indices.size() < 8)
			indices.push_back(i);
		else
			g.truncated = true;
	}
	for (size_t i = 0; i < std::min<size_t>(cap, d.edges_size()); ++i) {
		toolkit::checkpoint(budget);
		const auto& edge = d.edges(i);
		const auto& g = groups.at(group(edge));
		if (edge.ByteSizeLong() > output.remaining()) {
			truncated = true;
			break;
		}
		Json alternatives = Json::array(), conflicts = Json::array(), refs = Json::array(),
		     missing = Json::array();
		for (auto idx : g.support)
			if (idx != i)
				alternatives.push_back(reference(d.edges(idx).prerequisite()));
		for (auto idx : g.conflict)
			conflicts.push_back(reference(d.edges(idx).prerequisite()));
		bool unresolved = false;
		for (const auto& ref : edge.evidence_refs()) {
			unresolved |= !observed.contains(causality::key(ref));
			refs.push_back(reference(ref));
		}
		if (unresolved)
			missing.push_back("unresolved_edge_evidence");
		const auto from = causality::key(edge.prerequisite()), to = causality::key(edge.dependent());
		if (conflicting_arcs.contains({from, to}) && std::ranges::none_of(g.conflict, [&](size_t idx) {
			    return causality::key(d.edges(idx).prerequisite()) == from;
		    }))
			conflicts.push_back(reference(edge.prerequisite()));
		if (from == to || !observed.contains(from) || !observed.contains(to))
			missing.push_back("invalid_dependency_endpoints");
		if (!f::Relation_IsValid(edge.relation()) || edge.relation() == f::RELATION_UNSPECIFIED)
			missing.push_back("missing_relation");
		const auto& rule = edge.rule();
		auto sep = rule.rfind('/');
		auto version = sep == rule.npos ? window.solver_policy().rule_version() : rule.substr(sep + 1);
		if (g.truncated)
			missing.push_back("alternative_limit");
		if (refs.empty())
			missing.push_back("missing_evidence_refs");
		if (rule.empty())
			missing.push_back("missing_rule");
		const bool disputed = ambiguous || !conflicts.empty() || d.coverage().conflicting_ids();
		const auto decision = disputed                                         ? "disputed"
		                      : edge.grade() == f::SEMANTIC && missing.empty() ? "dependency"
		                                                                       : "candidate";
		Json row = {{"claim_id", sha256_hex(edge.SerializeAsString())},
		            {"scope", scope},
		            {"rule_id", rule.substr(0, sep)},
		            {"rule_version", version},
		            {"predicate", f::Relation_Name(edge.relation())},
		            {"prerequisite", reference(edge.prerequisite())},
		            {"dependent", reference(edge.dependent())},
		            {"evidence_refs", std::move(refs)},
		            {"alternatives", std::move(alternatives)},
		            {"contradicting_refs", std::move(conflicts)},
		            {"missing", std::move(missing)},
		            {"grade", f::EvidenceGrade_Name(edge.grade())},
		            {"reason", edge.reason()},
		            {"decision", decision}};
		if (!output.append(explanations, std::move(row))) {
			truncated = true;
			break;
		}
	}
	result["explanations"] = std::move(explanations);
	result["explanations_truncated"] = truncated;
}
}  // namespace etrace::report
