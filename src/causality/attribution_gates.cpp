#include "causality/attribution_gates.h"

#include <set>

#include "causality/collective_graph.h"

namespace etrace::causality::detail {
namespace {
std::string reconstruct(const v1::WindowInput& input, const v1::Diagnosis& reported, const SolveBudget& budget,
                        Solved& result) {
	auto& out = result.diagnosis;
	out.set_tenant(input.tenant());
	out.set_job_id(input.job_id());
	out.set_graph_revision(input.revision());
	const Window window(input, budget, out);
	if (window.incomplete_index)
		return "incomplete_graph";
	std::set<const v1::Event*> reached;
	std::set<EventKey> evidence;
	std::set<std::string> reasons;
	CollectiveGraph graph(window, budget, result, reached, evidence, reasons);
	for (const auto& edge : reported.aggregate_edges()) {
		if (window.stopped() || out.truncated())
			break;
		if (!edge.prerequisite().has_aggregate_id() || !edge.dependent().has_event())
			continue;
		auto id = key(edge.dependent().event());
		const auto* finish = window.find_event(id);
		if (!finish || finish->collective().phase() != v1::DEVICE_COMPLETE ||
		    !result.positions.emplace(id, result.events.size()).second)
			continue;
		result.events.push_back(finish);
		result.graph.emplace_back();
		graph.discover(result.events.size() - 1);
	}
	if (!window.limit_reason().empty())
		return std::string(window.limit_reason());
	return budget.interrupted() || out.truncated() ? "graph_budget" : "";
}
}  // namespace

AttributionGates::AttributionGates(const v1::WindowInput& input, const v1::Diagnosis& diagnosis,
                                   const SolveBudget& budget)
    : diagnosis_(diagnosis) {
	if (diagnosis.aggregate_edges().empty())
		return;
	Solved expected;
	limit_reason_ = reconstruct(input, diagnosis, budget, expected);
	if (!limit_reason_.empty())
		return;
	std::map<std::string_view, const v1::AggregateNode*> nodes;
	for (const auto& node : expected.diagnosis.aggregate_nodes())
		if (node.complete())
			nodes.emplace(node.aggregate_id(), &node);
	for (int i = 0; i < diagnosis.aggregate_nodes_size(); ++i) {
		const auto& node = diagnosis.aggregate_nodes(i);
		auto& gate = gates_[node.aggregate_id()];
		auto it = nodes.find(node.aggregate_id());
		if (gate.node || it == nodes.end()) {
			gate.ambiguous = true;
			continue;
		}
		// Slack belongs to the full critical path, outside the collective readiness proof.
		auto proof = node;
		proof.clear_slack_ns();
		if (proof.SerializeAsString() != it->second->SerializeAsString())
			gate.ambiguous = true;
		gate.node = i;
	}
	std::set<std::string> links;
	for (const auto& e : expected.diagnosis.aggregate_edges())
		links.insert(e.SerializeAsString());
	for (int i = 0; i < diagnosis.aggregate_edges_size(); ++i) {
		const auto& e = diagnosis.aggregate_edges(i);
		const auto& from = e.prerequisite();
		const auto& to = e.dependent();
		const bool matched = links.erase(e.SerializeAsString()) == 1;
		if (from.has_aggregate_id()) {
			if (!matched)
				gates_[from.aggregate_id()].ambiguous = true;
			if (to.has_event())
				incoming_[key(to.event())].push_back(i);
		}
		if (to.has_aggregate_id()) {
			auto& gate = gates_[to.aggregate_id()];
			if (!matched || !from.has_event() || !gate.inputs.emplace(key(from.event()), i).second)
				gate.ambiguous = true;
		}
	}
}

const std::vector<size_t>& AttributionGates::incoming(EventKey event) const {
	static const std::vector<size_t> empty;
	const auto it = incoming_.find(event);
	return it == incoming_.end() ? empty : it->second;
}

std::optional<GateWitness> AttributionGates::verify(size_t output, std::optional<EventKey> input) const {
	const auto& edge = diagnosis_.aggregate_edges(output);
	const auto& gate = gates_.at(edge.prerequisite().aggregate_id());
	if (!gate.node || gate.ambiguous || (input && !gate.inputs.contains(*input)))
		return {};
	const auto& node = diagnosis_.aggregate_nodes(*gate.node);
	if (static_cast<size_t>(node.members_size()) != gate.inputs.size())
		return {};
	GateWitness result{*gate.node, output, {}};
	for (const auto& member : node.members())
		result.inputs.push_back(gate.inputs.at(key(member.evidence())));
	return result;
}
}  // namespace etrace::causality::detail
