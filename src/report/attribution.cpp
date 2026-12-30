#include "causality/attribution_path.h"
#include "report/result.h"

#include <algorithm>
#include "toolkit/replay_service.h"

namespace etrace::report {
namespace {
Json trace(const causality::v1::WindowInput& w, const causality::v1::Diagnosis& d, const causality::SolveBudget& budget,
           const causality::v1::ImpactPath* path) {
	auto a = causality::attribution_path(w, d, budget, path);
	Json steps = Json::array();
	Json gates = Json::array();
	size_t remaining = std::min<size_t>(budget.max_result_bytes / 8, 256 * 1024);
	for (const auto& witness : a.gates) {
		toolkit::checkpoint(budget);
		const auto& node = d.aggregate_nodes(witness.node);
		const auto& output = d.aggregate_edges(witness.output);
		size_t bytes = node.ByteSizeLong() + output.ByteSizeLong();
		for (auto i : witness.inputs)
			bytes += d.aggregate_edges(i).ByteSizeLong();
		if (bytes > remaining) {
			a.truncated = true;
			a.blockers.emplace_back("collective_witness_byte_limit");
			break;
		}
		remaining -= bytes;
		Json inputs = Json::array();
		for (auto i : witness.inputs)
			inputs.push_back(Json::parse(toolkit::proto_json(d.aggregate_edges(i))));
		gates.push_back({{"node", Json::parse(toolkit::proto_json(node))},
		                 {"inputs", std::move(inputs)},
		                 {"output", Json::parse(toolkit::proto_json(output))}});
	}
	for (auto i : a.edges) {
		const auto& edge = d.edges(i);
		if (edge.ByteSizeLong() > remaining) {
			a.truncated = true;
			a.blockers.emplace_back("evidence_byte_limit");
			break;
		}
		remaining -= edge.ByteSizeLong();
		steps.push_back(Json::parse(toolkit::proto_json(edge)));
	}
	Json result = {{"target", Json::parse(toolkit::proto_json(w.target()))},
	               {"cutoff_ns", std::to_string(w.input_cutoff_ns())},
	               {"truncated", a.truncated},
	               {"blockers", a.blockers},
	               {"collective_witnesses", std::move(gates)},
	               {"edges", std::move(steps)}};
	if (path)
		result["path_reproduced"] = !a.truncated && a.blockers.empty() && d.status() != "FAILED";
	return result;
}
}  // namespace

Json attribution(const causality::v1::WindowInput& w, const causality::v1::Diagnosis& d,
                 const causality::SolveBudget& budget) {
	if (!d.has_impact_summary())
		return trace(w, d, budget, nullptr);
	Json checks = Json::array();
	size_t paths = 0;
	bool truncated = false;
	bool incomplete = w.truncated() || d.truncated();
	for (const auto& target : d.impact_summary().targets()) {
		if (target.paths().empty())
			continue;
		if (checks.size() >= 3 || paths >= budget.max_branches) {
			truncated = true;
			break;
		}
		toolkit::checkpoint(budget);
		auto reverse = w;
		*reverse.mutable_target() = target.target();
		auto replayed = toolkit::replay(reverse, {budget});
		Json witnesses = Json::array();
		for (const auto& path : target.paths()) {
			if (paths >= std::min<size_t>(budget.max_branches, 8)) {
				truncated = true;
				break;
			}
			++paths;
			auto witness = trace(reverse, replayed, budget, &path);
			incomplete |= witness.at("truncated").get<bool>();
			witnesses.push_back(std::move(witness));
		}
		checks.push_back({{"reverse_status", replayed.status()}, {"paths", std::move(witnesses)}});
		if (truncated)
			break;
	}
	return {{"derived_reverse_checks", std::move(checks)}, {"truncated", truncated || incomplete}};
}
}  // namespace etrace::report
