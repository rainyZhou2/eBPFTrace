#include "analysis/chakra.h"

#include <algorithm>
#include <cstdint>
#include <map>
#include <string>
#include <string_view>
#include <vector>

#include "core/causality/facts.h"

namespace etrace::causality {
namespace {

void append_escaped(std::string& out, std::string_view s) {
	out.push_back('"');
	for (unsigned char c : s) {
		switch (c) {
			case '"':
				out += "\\\"";
				break;
			case '\\':
				out += "\\\\";
				break;
			case '\b':
				out += "\\b";
				break;
			case '\f':
				out += "\\f";
				break;
			case '\n':
				out += "\\n";
				break;
			case '\r':
				out += "\\r";
				break;
			case '\t':
				out += "\\t";
				break;
			default:
				if (c < 0x20) {
					static constexpr char hex[] = "0123456789abcdef";
					out += "\\u00";
					out.push_back(hex[c >> 4]);
					out.push_back(hex[c & 0xf]);
				} else {
					out.push_back(static_cast<char>(c));
				}
		}
	}
	out.push_back('"');
}

const char* chakra_node_type(const v1::GraphNode& node) {
	if (node.kind() == "collective") {
		return "COMM_COLL_NODE";
	}
	if (node.kind() == "rdma") {
		return "COMM_SEND_NODE";
	}
	if (node.kind() == "activity" || node.kind() == "execution") {
		return "COMP_NODE";
	}
	return "METADATA_NODE";
}

uint64_t duration_micros(const v1::GraphNode& node) {
	if (node.has_begin() && node.has_end()) {
		if (auto ns = elapsed(node.begin(), node.end())) {
			return *ns / 1000ULL;
		}
	}
	return 0;
}

}  // namespace

std::string export_chakra_et_json(const v1::Diagnosis& diagnosis) {
	std::map<EventKey, uint64_t> id_map;
	for (int i = 0; i < diagnosis.nodes_size(); ++i) {
		id_map.emplace(key(diagnosis.nodes(i).event()), static_cast<uint64_t>(i + 1));
	}

	std::map<std::string_view, uint64_t> aggregates;
	for (const auto& gate : diagnosis.aggregate_nodes()) {
		if (gate.complete())
			aggregates.emplace(gate.aggregate_id(), diagnosis.nodes_size() + aggregates.size() + 1);
	}
	std::vector<std::vector<uint64_t>> ctrl_deps(diagnosis.nodes_size() + aggregates.size());
	auto resolve = [&](const v1::NodeRef& ref) -> uint64_t {
		if (ref.has_event()) {
			const auto it = id_map.find(key(ref.event()));
			return it == id_map.end() ? 0 : it->second;
		}
		const auto it = aggregates.find(ref.aggregate_id());
		return it == aggregates.end() ? 0 : it->second;
	};
	for (const auto& edge : diagnosis.aggregate_edges()) {
		if (edge.grade() != v1::SEMANTIC)
			continue;
		auto pre = resolve(edge.prerequisite());
		auto dep = resolve(edge.dependent());
		if (pre && dep)
			ctrl_deps[dep - 1].push_back(pre);
	}
	for (const auto& edge : diagnosis.edges()) {
		if (edge.grade() != v1::SEMANTIC) {
			continue;
		}
		auto pre = id_map.find(key(edge.prerequisite()));
		auto dep = id_map.find(key(edge.dependent()));
		if (pre == id_map.end() || dep == id_map.end()) {
			continue;
		}
		ctrl_deps[dep->second - 1].push_back(pre->second);
	}
	for (auto& deps : ctrl_deps) {
		std::ranges::sort(deps);
		deps.erase(std::unique(deps.begin(), deps.end()), deps.end());
	}

	std::string out;
	out.reserve(256 + static_cast<size_t>(diagnosis.nodes_size()) * 256);
	out += "{\"schema\":\"1.0.2-chakra.0.0.4\",\"generator\":\"etrace\",";
	out += "\"metadata\":{\"tenant\":";
	append_escaped(out, diagnosis.tenant());
	out += ",\"job_id\":";
	append_escaped(out, diagnosis.job_id());
	out += ",\"status\":";
	append_escaped(out, diagnosis.status());
	out += ",\"clock_quality\":";
	append_escaped(out, diagnosis.clock_quality());
	out += ",\"graph_revision\":" + std::to_string(diagnosis.graph_revision()) + "},\"nodes\":[";

	auto append_dependencies = [&](size_t index) {
		out += ",\"ctrl_deps\":[";
		const auto& deps = ctrl_deps[index];
		for (size_t j = 0; j < deps.size(); ++j) {
			if (j > 0) {
				out.push_back(',');
			}
			out += std::to_string(deps[j]);
		}
	};
	for (int i = 0; i < diagnosis.nodes_size(); ++i) {
		const auto& node = diagnosis.nodes(i);
		if (i > 0) {
			out.push_back(',');
		}
		const uint64_t nid = static_cast<uint64_t>(i + 1);
		out += "{\"id\":" + std::to_string(nid) + ",\"name\":";
		std::string name = node.operation().empty() ? (node.kind() + ":" + node.event().source_instance() +
		                                               "#" + std::to_string(node.event().sequence()))
		                                            : node.operation();
		append_escaped(out, name);
		out += ",\"type\":";
		append_escaped(out, chakra_node_type(node));
		out += ",\"duration_micros\":" + std::to_string(duration_micros(node));
		append_dependencies(i);
		out += "],\"attr\":[{\"name\":\"host\",\"string_val\":";
		append_escaped(out, node.host());
		out += "},{\"name\":\"provider\",\"string_val\":";
		append_escaped(out, node.provider());
		out += "},{\"name\":\"source_instance\",\"string_val\":";
		append_escaped(out, node.event().source_instance());
		out += "},{\"name\":\"sequence\",\"uint64_val\":" + std::to_string(node.event().sequence()) + "}";
		if (node.has_rank()) {
			out += ",{\"name\":\"rank\",\"uint32_val\":" + std::to_string(node.rank()) + "}";
		}
		if (node.has_slack_ns()) {
			out += ",{\"name\":\"slack_ns\",\"uint64_val\":" + std::to_string(node.slack_ns()) + "}";
		}
		out += "]}";
	}
	for (const auto& gate : diagnosis.aggregate_nodes()) {
		if (!gate.complete())
			continue;
		const auto id = aggregates.at(gate.aggregate_id());
		if (id > 1)
			out.push_back(',');
		out += "{\"id\":" + std::to_string(id) + ",\"name\":";
		append_escaped(out, v1::Predicate_Name(gate.predicate()));
		out += ",\"type\":\"METADATA_NODE\",\"duration_micros\":0";
		append_dependencies(id - 1);
		out += "],\"attr\":[{\"name\":\"aggregate_id\",\"string_val\":";
		append_escaped(out, gate.aggregate_id());
		out += "}]}";
	}
	out += "]}";
	return out;
}

}  // namespace etrace::causality
