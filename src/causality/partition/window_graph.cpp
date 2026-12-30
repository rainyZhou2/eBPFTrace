#include "causality/partition/window_graph.h"
#include <algorithm>
#include <format>
#include "core/causality/facts.h"
#include "platform/digest.h"
#include "platform/error.h"

namespace etrace::causality::partition {
namespace {
struct LocalSource {
	std::set<std::string> parents, resources;
	std::string producer, hashes;
	uint64_t first = UINT64_MAX, last = 0, bytes = 0, rows = 0;
	bool required = false;
};
}  // namespace
v2::LeafGraph index_leaf(const v1::WindowInput& input, size_t shard, size_t segment, const SolveBudget& budget) {
	if (!segment || input.truncated() || static_cast<size_t>(input.events_size()) > budget.max_events)
		throw Error("partition input truncated");
	std::map<std::pair<std::string, uint64_t>, LocalSource> local;
	size_t bytes = 0, edges = 0;
	std::vector<std::string> hashes;
	for (const auto& e : input.events()) {
		if (budget.interrupted())
			throw Error("partition cancelled");
		bytes += e.ByteSizeLong();
		edges += e.dependencies_size();
		if (bytes > budget.max_input_bytes || edges > budget.max_edges)
			throw Error("partition input limit");
		const auto& id = e.id().source_instance();
		auto& item = local[{id, e.id().sequence() / segment}];
		const auto producer = sha256_hex(std::format("{}:{}{}", e.host_id().size(), e.host_id(), e.provider()));
		if (!item.rows)
			item.producer = producer;
		const auto sequence = e.id().sequence();
		if (item.rows && (sequence <= item.last || sequence - item.last != 1))
			item.required = true;
		item.first = std::min(item.first, sequence);
		item.last = std::max(item.last, sequence);
		item.bytes += e.ByteSizeLong();
		++item.rows;
		hashes.push_back(sha256_hex(e.SerializeAsString()));
		item.hashes += hashes.back();
		item.required |= !valid(e) || e.job_id() != input.job_id() || item.producer != producer ||
		                 (!e.has_execution() && !e.has_observation()) || e.has_execution_scope() ||
		                 e.has_replay_resource() || e.has_allocation() || e.has_delay_controls() ||
		                 !e.capture_ref().empty() || !e.trace_id().empty() || !e.span_id().empty();
		auto link = [&](const v1::Identity& r) {
			if (!valid(r)) {
				item.required = true;
				return;
			}
			if (item.resources.emplace(sha256_hex(r.SerializeAsString())).second &&
			    ++edges > budget.max_edges)
				throw Error("partition resource limit");
		};
		if (e.has_actor())
			link(e.actor());
		for (auto& resource : e.resources())
			link(resource);
		for (auto& r : e.wait().prerequisites())
			link(r);
		for (const auto& dep : e.dependencies()) {
			if (dep.has_resource())
				link(dep.resource());
			for (auto* parent : {&dep.prerequisite(), &dep.via_gate()})
				if (valid(*parent) && parent->source_instance() != id)
					item.parents.insert(parent->source_instance());
		}
		if (e.has_gap() && !e.gap().affected_source().empty())
			item.parents.insert(e.gap().affected_source());
	}
	std::ranges::sort(hashes);
	std::string inventory;
	for (const auto& hash : hashes)
		inventory += hash;
	v2::LeafGraph out;
	out.set_inventory(sha256_hex(inventory));
	out.set_shard(shard);
	out.set_edges(edges);
	for (auto& [id, item] : local) {
		auto& port = *out.add_sources();
		port.set_id(id.first);
		port.set_required(item.required);
		port.set_rows(item.rows);
		port.set_bytes(item.bytes);
		port.set_first(item.first);
		port.set_last(item.last);
		port.set_producer(item.producer);
		port.set_digest(sha256_hex(item.hashes));
		for (auto& p : item.parents)
			port.add_prerequisites(p);
		for (auto& r : item.resources)
			port.add_resources(r);
	}
	if (out.ByteSizeLong() > budget.max_result_bytes)
		throw Error("partition summary limit");
	return out;
}
bool covers(const v2::LeafGraph& graph, const v2::PlanManifest& plan, size_t i) {
	if (i >= static_cast<size_t>(plan.shard_inputs_size()) || plan.row_counts_size() != plan.shard_inputs_size() ||
	    plan.byte_counts_size() != plan.shard_inputs_size() || graph.shard() != i ||
	    graph.inventory() != plan.shard_inputs(i) || graph.edges() > plan.max_edges())
		return false;
	uint64_t rows = 0, bytes = 0;
	std::string last;
	uint64_t prior = 0;
	for (const auto& port : graph.sources()) {
		if (port.id().empty() || port.id() < last || (port.id() == last && port.first() <= prior) ||
		    !port.rows() || port.rows() > plan.max_events() || port.bytes() > plan.max_bytes() ||
		    !port.first() || port.last() < port.first())
			return false;
		last = port.id();
		prior = port.last();
		rows += port.rows();
		bytes += port.bytes();
	}
	return rows == plan.row_counts(i) && bytes == plan.byte_counts(i);
}

bool WindowGraph::append(const v2::LeafGraph& graph, const SolveBudget& budget) {
	if (!graph.sources().empty() && graph.runs().empty())
		fixed_ = false;
	for (auto& run : graph.runs()) {
		endpoint_bytes_ += run.ByteSizeLong();
		if (!fixed_ || endpoint_bytes_ > budget.max_input_bytes || runs_.size() >= 4096) {
			fixed_ = false;
			break;
		}
		runs_.push_back(run);
		evidence_.push_back(graph.evidence_digest());
	}
	for (auto& port : graph.sources()) {
		entries_ += 1 + port.prerequisites_size() + port.resources_size();
		if (entries_ > 524288 || budget.interrupted())
			return false;
		auto& node = sources_[port.id()];
		if (!node.rows)
			node.producer = port.producer();
		if (!node.proofs.emplace(port.first(), port.digest()).second)
			return false;
		node.required |= port.required() || node.producer != port.producer();
		node.rows += port.rows();
		node.bytes += port.bytes();
		node.first = std::min(node.first, port.first());
		node.last = std::max(node.last, port.last());
		node.parents.insert(port.prerequisites().begin(), port.prerequisites().end());
		for (auto& r : port.resources()) {
			resources_[r].insert(port.id());
			node.resources.insert(r);
		}
	}
	return true;
}
bool WindowGraph::verifies(const v1::WindowInput& input, const std::vector<std::string>& selected,
                           size_t segment) const {
	if (!segment)
		return false;
	std::map<std::string, std::map<uint64_t, std::string>> observed;
	for (const auto& event : input.events()) {
		const auto& id = event.id().source_instance();
		if (!std::ranges::binary_search(selected, id))
			return false;
		const auto source = sources_.find(id);
		if (source == sources_.end())
			return false;
		// A byte-limited leaf may end inside a sequence segment. Each cut has its own proof.
		const auto sequence = event.id().sequence();
		const auto& proofs = source->second.proofs;
		const auto next = proofs.upper_bound(sequence);
		if (next == proofs.begin() || std::prev(next)->first / segment != sequence / segment)
			return false;
		observed[id][std::prev(next)->first] += sha256_hex(event.SerializeAsString());
	}
	for (const auto& id : selected) {
		auto item = sources_.find(id);
		const auto& groups = observed[id];
		if (item == sources_.end()) {
			if (!groups.empty())
				return false;
			continue;
		}
		if (item->second.proofs.size() != groups.size())
			return false;
		for (auto& [first, digest] : item->second.proofs) {
			auto group = groups.find(first);
			if (group == groups.end() || sha256_hex(group->second) != digest)
				return false;
		}
	}
	return true;
}
std::vector<std::string> WindowGraph::select(const std::string& target, const SolveBudget& budget) const {
	std::set<std::string> selected, expanded;
	std::vector<std::string> pending{target};
	for (const auto& [id, node] : sources_)
		if (node.required || node.rows - 1 != node.last - node.first)
			pending.push_back(id);
	size_t rows = 0, bytes = 0;
	while (!pending.empty()) {
		std::string id = std::move(pending.back());
		pending.pop_back();
		if (!selected.insert(id).second)
			continue;
		if (selected.size() > 4096 || budget.interrupted())
			return {};
		auto found = sources_.find(id);
		if (found == sources_.end())
			continue;
		const auto& node = found->second;
		rows += node.rows;
		bytes += node.bytes;
		if (rows > budget.max_events || bytes > budget.max_input_bytes)
			return {};
		pending.insert(pending.end(), node.parents.begin(), node.parents.end());
		for (auto& r : node.resources)
			if (expanded.insert(r).second) {
				const auto& linked = resources_.at(r);
				pending.insert(pending.end(), linked.begin(), linked.end());
			}
	}
	return {selected.begin(), selected.end()};
}
}  // namespace etrace::causality::partition
