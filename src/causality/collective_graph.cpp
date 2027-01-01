#include "causality/collective_graph.h"

#include <algorithm>
#include <limits>

#include "causality/rules.h"
#include "platform/digest.h"

namespace etrace::causality::detail {
namespace {

using Op = Collectives::Operation;
using Group = Collectives::Group;

bool proxy_interval(const v1::Event& event) {
	return event.stamp().domain() == "unix_proxy" && event.provider() == "etrace-nccl" &&
	       event.collective().phase_origin() == "nccl_proxy_callback";
}

const v1::Identity* group_resource(const v1::Event& event) {
	const auto& c = event.collective();
	for (const auto& r : event.resources())
		if (r.kind() == "collective_group" && stable(r) && r.scope() == event.job_id() &&
		    r.opaque_id() == c.group_uuid() && r.generation() == c.membership_epoch())
			return &r;
	return nullptr;
}

bool covered(const Window& window, const v1::Event& event) {
	const auto* resource = group_resource(event);
	return resource && !window.incomplete_index && !window.gaps.contains(event.id().source_instance()) &&
	       window.lifecycle_allows(event, *resource) && window.contains_interval(event);
}

bool exchange_peers(const Group& group, const v1::CollectiveActivity& c, std::set<uint32_t>& ranks) {
	if (!c.has_exchange())
		return false;
	std::map<uint32_t, uint64_t> receives;
	for (const auto& peer : c.exchange().receives()) {
		if (!peer.bytes() || !group.members().contains(peer.rank()) ||
		    !receives.emplace(peer.rank(), peer.bytes()).second)
			return false;
		ranks.insert(peer.rank());
	}
	const auto sender = group.exchange.find(c.rank());
	ranks.insert(c.rank());
	return sender == group.exchange.end() ? receives.empty() : sender->second == receives;
}

bool select_winners(const Group& group, const Window& window, v1::AggregateNode& node, std::set<uint32_t>& ranks) {
	std::vector<std::tuple<int64_t, int64_t, uint32_t>> eligible;
	for (auto rank : group.members()) {
		if (window.interrupted())
			return false;
		const auto* ready = group.ready(rank);
		if (!ready || !covered(window, *ready) || ready->collective().outcome() == v1::OUTCOME_UNSPECIFIED)
			return false;
		if (ready->collective().outcome() != v1::SATISFIED) {
			node.add_failed_ranks(rank);
			continue;
		}
		const auto time = time_range(start(*ready));
		if (!time)
			return false;
		eligible.emplace_back(time->earliest, time->latest, rank);
	}
	const auto quorum = node.quorum();
	if (!quorum || quorum > eligible.size())
		return false;
	std::ranges::sort(eligible);
	int64_t latest = std::numeric_limits<int64_t>::min();
	for (size_t i = 0; i < quorum; ++i) {
		latest = std::max(latest, std::get<1>(eligible[i]));
		ranks.insert(std::get<2>(eligible[i]));
	}
	return quorum == eligible.size() || latest < std::get<0>(eligible[quorum]);
}

using Partition = v1::AggregateNode::Partition;
constexpr size_t kPartitionRanks = 256;
constexpr uint64_t kTimeCutNs = 1'000'000'000;

template <class Summary>
void record_time(Summary& node, const TimeRange& t) {
	if (!node.has_maximum_ready_ns() || t.earliest > node.maximum_ready_ns()) {
		if (node.has_maximum_ready_ns())
			node.set_second_ready_ns(node.maximum_ready_ns());
		node.set_maximum_ready_ns(t.earliest);
	} else if (!node.has_second_ready_ns() || t.earliest > node.second_ready_ns())
		node.set_second_ready_ns(t.earliest);
	if (!node.has_upper_ready_ns() || t.latest > node.upper_ready_ns()) {
		if (node.has_upper_ready_ns())
			node.set_second_upper_ns(node.upper_ready_ns());
		node.set_upper_ready_ns(t.latest);
	} else if (!node.has_second_upper_ns() || t.latest > node.second_upper_ns())
		node.set_second_upper_ns(t.latest);
}

void merge_ready(Partition& merged, const Partition& child) {
	if (child.has_maximum_ready_ns())
		record_time(merged, {child.maximum_ready_ns(), child.upper_ready_ns()});
	if (child.has_second_ready_ns())
		record_time(merged, {child.second_ready_ns(), child.second_upper_ns()});
}

// Leaves describe disjoint positions in the sorted required set. The digest commits to gaps as well as ready times.
bool reduce_partitions(v1::AggregateNode& node, const std::set<uint32_t>& required, const SolveBudget& budget) {
	std::vector<Partition> level;
	size_t offset = 0;
	int index = 0;
	auto next = required.begin();
	while (next != required.end()) {
		if (budget.interrupted())
			return false;
		size_t count = 0;
		int64_t lo = INT64_MAX, hi = INT64_MIN;
		auto& item = level.emplace_back();
		item.set_offset(offset);
		std::string bits(kPartitionRanks / 8, '\0');
		const int first = index;
		v1::AggregateNode proof;
		proof.set_aggregate_id(node.aggregate_id());
		for (; count < kPartitionRanks && next != required.end(); ++count, ++next) {
			if (index == node.members_size() || node.members(index).rank() != *next) {
				item.add_missing_ranks(*next);
				continue;
			}
			const auto& member = node.members(index);
			lo = std::min(lo, member.earliest_ns());
			hi = std::max(hi, member.latest_ns());
			if (count && distance(lo, hi) > kTimeCutNs)
				break;
			++index;
			*proof.add_members() = member;
			record_time(item, {member.earliest_ns(), member.latest_ns()});
			bits[count / 8] |= static_cast<char>(1U << (count % 8));
		}
		item.set_count(count);
		bits.resize((count + 7) / 8);
		item.set_ready_bitmap(std::move(bits));
		for (auto i = first; i < index; ++i)
			if (node.members(i).latest_ns() >= item.maximum_ready_ns())
				*item.add_latest_refs() = node.members(i).evidence();
		*proof.add_partitions() = item;
		item.set_input_digest(sha256_hex(proof.SerializeAsString()));
		*node.add_partitions() = item;
		offset += count;
	}
	if (index != node.members_size() || level.empty())
		return false;
	while (level.size() > 1) {
		std::vector<Partition> parents;
		for (size_t i = 0; i < level.size(); i += 2) {
			if (i + 1 == level.size()) {
				parents.push_back(std::move(level[i]));
				break;
			}
			const auto& left = level[i];
			const auto& right = level[i + 1];
			if (left.offset() + left.count() != right.offset())
				return false;
			auto& parent = parents.emplace_back();
			parent.set_offset(left.offset());
			parent.set_count(left.count() + right.count());
			auto bits = left.ready_bitmap();
			bits.resize((parent.count() + 7) / 8);
			for (uint32_t bit = 0; bit < right.count(); ++bit) {
				if (right.ready_bitmap()[bit / 8] & (1U << (bit % 8))) {
					const auto position = left.count() + bit;
					bits[position / 8] |= static_cast<char>(1U << (position % 8));
				}
			}
			parent.set_ready_bitmap(std::move(bits));
			parent.set_input_digest(sha256_hex(left.input_digest() + right.input_digest()));
			merge_ready(parent, left);
			merge_ready(parent, right);
		}
		level = std::move(parents);
	}
	const auto& root = level.front();
	if (root.offset() || root.count() != required.size() || root.ready_bitmap() != node.ready_bitmap())
		return false;
	node.set_partition_digest(root.input_digest());
	if (root.has_maximum_ready_ns()) {
		node.set_maximum_ready_ns(root.maximum_ready_ns());
		node.set_upper_ready_ns(root.upper_ready_ns());
	}
	if (root.has_second_ready_ns()) {
		node.set_second_ready_ns(root.second_ready_ns());
		node.set_second_upper_ns(root.second_upper_ns());
	}
	return true;
}

void identify(v1::AggregateNode& node, const Solved& result, const v1::CollectiveActivity& c,
              const std::set<uint32_t>& ranks, std::optional<uint32_t> destination) {
	v1::CollectiveActivity key;
	for (auto rank : ranks)
		key.add_members(rank);
	node.set_required_member_digest(sha256_hex(key.SerializeAsString()));
	key.clear_members();
	key.set_membership_ref(c.membership_ref());
	key.set_group_uuid(c.group_uuid());
	key.set_membership_epoch(c.membership_epoch());
	key.set_sequence_namespace(c.sequence_namespace());
	key.set_sequence(c.sequence());
	key.set_attempt(c.attempt());
	key.set_rank_space(c.rank_space());
	if (destination)
		key.set_dst_rank(*destination);
	v1::Diagnosis identity;
	identity.set_tenant(result.diagnosis.tenant());
	identity.set_job_id(result.diagnosis.job_id());
	auto& descriptor = *identity.add_aggregate_nodes();
	descriptor.set_predicate(node.predicate());
	descriptor.set_required_member_digest(node.required_member_digest());
	if (node.has_quorum())
		descriptor.set_quorum(node.quorum());
	const auto prefix = identity.SerializeAsString();
	node.set_aggregate_id(sha256_hex(std::to_string(prefix.size()) + "/" + prefix + key.SerializeAsString()));
}

bool edge(const Window& window, v1::Diagnosis& report, v1::NodeRef before, v1::NodeRef after) {
	v1::AggregateEdge e;
	*e.mutable_prerequisite() = std::move(before);
	*e.mutable_dependent() = std::move(after);
	e.set_grade(v1::SEMANTIC);
	e.set_relation(v1::RELATION_COLLECTIVE_GATE);
	e.set_rule("R-NCCL-02/2");
	if (!report.has_impact_summary() && !window.admit_witness(v1::Diagnosis::kAggregateEdgesFieldNumber, e))
		return false;
	*report.add_aggregate_edges() = std::move(e);
	return true;
}

}  // namespace

v1::NodeRef node_ref(const Solved& result, size_t position) {
	v1::NodeRef ref;
	if (position < result.events.size())
		*ref.mutable_event() = result.events[position]->id();
	else
		ref.set_aggregate_id(result.diagnosis.aggregate_nodes(position - result.events.size()).aggregate_id());
	return ref;
}

CollectiveGraph::CollectiveGraph(const Window& window, const SolveBudget& budget, Solved& result,
                                 std::set<const v1::Event*>& reached, std::set<EventKey>& evidence,
                                 std::set<std::string>& reasons)
    : window_(window), budget_(budget), result_(result), reached_(reached), evidence_(evidence), reasons_(reasons) {}

size_t CollectiveGraph::remaining_edges() const {
	const auto& out = result_.diagnosis;
	const auto used = static_cast<size_t>(out.edges_size()) + out.aggregate_edges_size();
	return used < budget_.max_edges ? budget_.max_edges - used : 0;
}

bool CollectiveGraph::build(const GateKey& gate_key, Gate& gate, const Group& group, const v1::Event& event) {
	auto& out = result_.diagnosis;
	const auto& c = event.collective();
	if (window_.indexed_units + static_cast<size_t>(out.aggregate_nodes_size()) >= budget_.max_events) {
		mark_boundary(out, event.id(), "aggregate_node_budget_exhausted");
		return false;
	}
	std::set<uint32_t> subset;
	v1::AggregateNode node;
	node.set_predicate(v1::ALL);
	auto scan = [&](size_t count) {
		if (count > budget_.max_edges - scans_) {
			mark_boundary(out, event.id(), "aggregate_index_budget_exhausted");
			return false;
		}
		scans_ += count;
		return window_.scan_candidates(count);
	};
	const auto op = group.operation;
	if (op == Op::from_root) {
		subset = {c.rank(), c.operation().root()};
	} else if (op == Op::exchange) {
		if (!window_.scan_candidates(c.exchange().receives_size()) || !exchange_peers(group, c, subset)) {
			reasons_.insert("unverified_exchange_matrix");
			return false;
		}
	} else if (op == Op::any || op == Op::quorum) {
		if (!scan(group.members().size()))
			return false;
		node.set_predicate(op == Op::any ? v1::ANY : v1::QUORUM);
		node.set_quorum(op == Op::any ? 1 : c.quorum());
		if (!select_winners(group, window_, node, subset)) {
			reasons_.insert("unverified_collective_winners");
			return false;
		}
	}
	const auto& required = subset.empty() ? group.members() : subset;
	if (required.size() >= remaining_edges()) {
		mark_boundary(out, event.id(), "aggregate_edge_budget_exhausted");
		return false;
	}
	if (!scan(required.size()) || (group.snapshot && !scan(group.snapshot->chunks.size())))
		return false;
	identify(node, result_, c, required, gate_key.second);
	if (group.snapshot) {
		for (const auto& [_, chunk] : group.snapshot->chunks) {
			if (window_.interrupted())
				return false;
			if (window_.gaps.contains(chunk->id().source_instance()))
				node.set_reason("membership_coverage_gap");
			*node.add_membership_refs() = chunk->id();
			evidence_.insert(key(chunk->id()));
		}
	}
	std::string bitmap((required.size() + 7) / 8, '\0');
	int64_t earliest = INT64_MAX, latest = INT64_MIN;
	size_t position = 0;
	for (auto rank : required) {
		if (budget_.interrupted())
			return false;
		const size_t bit = position++;
		const auto* ready = group.ready(rank);
		if (!ready || !covered(window_, *ready)) {
			node.add_missing_ranks(rank);
			if (node.reason().empty())
				node.set_reason(ready ? "unverified_collective_ready" : "missing_device_ready");
			continue;
		}
		auto& member = *node.add_members();
		member.set_rank(rank);
		*member.mutable_evidence() = ready->id();
		evidence_.insert(key(ready->id()));
		const auto& stamp = start(*ready);
		const auto time = time_range(stamp);
		member.set_earliest_ns(time->earliest);
		member.set_latest_ns(time->latest);
		earliest = std::min(earliest, time->earliest);
		latest = std::max(latest, time->latest);
		if (required.size() <= kPartitionRanks)
			record_time(node, *time);
		auto& raw = gate.latest_raw[{ready->host_id(), stamp.domain(), stamp.calibration_epoch()}];
		raw = std::max(raw, stamp.raw_ns());
		bitmap[bit / 8] |= static_cast<char>(1U << (bit % 8));
	}
	node.set_ready_bitmap(std::move(bitmap));
	if (required.size() > kPartitionRanks || (earliest < latest && distance(earliest, latest) > kTimeCutNs)) {
		if (!scan(required.size()) || !reduce_partitions(node, required, budget_) ||
		    !scan(2ULL * node.partitions_size())) {
			mark_boundary(out, event.id(), "unverified_collective_partition");
			return false;
		}
	}
	node.set_complete(node.reason().empty());
	if (!node.complete()) {
		node.clear_upper_ready_ns();
		node.clear_second_upper_ns();
		reasons_.insert(node.reason());
	} else {
		for (const auto& member : node.members())
			if (member.latest_ns() >= node.maximum_ready_ns())
				node.add_latest_ranks(member.rank());
	}
	if (!out.has_impact_summary() && !window_.admit_witness(v1::Diagnosis::kAggregateNodesFieldNumber, node))
		return false;
	gate.index = out.aggregate_nodes_size();
	*out.add_aggregate_nodes() = std::move(node);
	return true;
}

void CollectiveGraph::record_early_proxy(const v1::Event& ready, const v1::Event& done, const v1::Event& kernel) {
	auto& out = result_.diagnosis;
	reasons_.insert(kEarlyProxy);
	evidence_.insert(key(ready.id()));
	evidence_.insert(key(kernel.id()));
	if (out.evidence_gaps_size() >= kMaxEvidenceGaps)
		return;
	v1::EvidenceGap gap;
	gap.set_code(kEarlyProxy);
	gap.set_affected_claim("nccl_device_completion");
	gap.set_begin_ns(time_range(done.stamp())->latest);
	gap.set_end_ns(time_range(kernel.activity().end())->earliest);
	*gap.mutable_scope() = done.collective().device();
	gap.set_recoverability("requires_correction");
	for (const auto* fact : {&done, &ready, &kernel})
		*gap.add_evidence_refs() = fact->id();
	if (window_.admit_witness(v1::Diagnosis::kEvidenceGapsFieldNumber, gap))
		*out.add_evidence_gaps() = std::move(gap);
}

CollectiveGraph::Completion CollectiveGraph::discover(size_t output) {
	const auto& event = *result_.events[output];
	const auto& c = event.collective();
	if (c.phase() != v1::DEVICE_COMPLETE)
		return Completion::unavailable;
	if (window_.incomplete_index) {
		reasons_.insert("window_too_large");
		return Completion::unavailable;
	}
	const auto* group = window_.collectives.find(c);
	if (!group || group->conflict || group->incomplete || group->operation == Op::pair)
		return Completion::unavailable;
	const auto op = group->operation;
	if (op == Op::unknown || ((op == Op::from_root || op == Op::to_root) && !c.operation().has_root())) {
		reasons_.insert("unverified_collective_semantics");
		return Completion::unavailable;
	}
	if (c.outcome() != v1::SATISFIED || !covered(window_, event)) {
		reasons_.insert("unverified_collective_completion");
		return Completion::unavailable;
	}
	if ((op == Op::from_root && c.operation().root() == c.rank()) ||
	    (op == Op::to_root && c.operation().root() != c.rank()))
		return Completion::unavailable;
	const bool per_output = op == Op::from_root || op == Op::exchange;
	auto [it, inserted] =
	        gates_.try_emplace({Collectives::key(c), per_output ? std::optional(c.rank()) : std::nullopt});
	auto& gate = it->second;
	const bool built = !inserted || build(it->first, gate, *group, event);
	const bool proxy = proxy_interval(event);
	const auto* ready = proxy && op == Op::all ? group->ready(c.rank()) : nullptr;
	const auto* early = ready && !window_.stopped() && covered(window_, *ready)
	                            ? check_proxy_completion(window_, *ready, event).early_kernel
	                            : nullptr;
	if (early) {
		gate.early_proxy = true;
		record_early_proxy(*ready, event, *early);
	}
	if (!built) {
		const auto state = early ? Completion::rejected : Completion::unavailable;
		gates_.erase(it);
		return state;
	}
	auto& out = result_.diagnosis;
	const auto& node = out.aggregate_nodes(gate.index);
	const auto& finish = start(event);
	const auto raw = gate.latest_raw.find({event.host_id(), finish.domain(), finish.calibration_epoch()});
	// The NCCL proxy stores the midpoint of a callback bracket, not a clock reading of device completion.
	const bool clock_conflict =
	        node.complete() && (node.maximum_ready_ns() > time_range(finish)->latest ||
	                            (!proxy && raw != gate.latest_raw.end() && raw->second > finish.raw_ns()));
	if (clock_conflict)
		reasons_.insert("clock_order_conflict");
	if (early)
		return Completion::rejected;
	if (!node.complete() || clock_conflict || window_.stopped())
		return Completion::unavailable;
	if (remaining_edges() <= (gate.outputs.empty() ? static_cast<size_t>(node.members_size()) : 0)) {
		mark_boundary(out, event.id(), "aggregate_edge_budget_exhausted");
		return Completion::unavailable;
	}
	v1::NodeRef ref;
	ref.set_aggregate_id(node.aggregate_id());
	if (gate.outputs.empty()) {
		for (const auto& member : node.members()) {
			if (window_.interrupted())
				return Completion::unavailable;
			const auto* input = window_.find_event(key(member.evidence()));
			auto [position, fresh] = result_.positions.emplace(key(input->id()), result_.events.size());
			if (fresh) {
				result_.events.push_back(input);
				result_.graph.emplace_back();
				reached_.insert(input);
			}
			gate.inputs.push_back(position->second);
			if (!edge(window_, out, node_ref(result_, position->second), ref))
				return Completion::unavailable;
		}
	}
	gate.outputs.push_back(output);
	return edge(window_, out, ref, node_ref(result_, output)) ? Completion::linked : Completion::unavailable;
}

void CollectiveGraph::link() {
	const auto base = result_.events.size();
	result_.graph.resize(base + result_.diagnosis.aggregate_nodes_size());
	for (auto& [_, gate] : gates_) {
		const auto index = base + gate.index;
		result_.graph[index].duration = 0;
		result_.graph[index].prerequisites = std::move(gate.inputs);
		for (auto output : gate.outputs)
			result_.graph[output].prerequisites.push_back(index);
	}
}

bool CollectiveGraph::compatible_peers(const v1::CollectiveSummary& summary) const {
	const auto count = static_cast<size_t>(summary.phases_size());
	if (count > window_.scans_left() || !window_.scan_candidates(count))
		return false;
	for (const auto& phase : summary.phases()) {
		if (window_.interrupted())
			return false;
		if (phase.phase() != v1::DEVICE_COMPLETE)
			continue;
		const auto* done = window_.find_event(key(phase.evidence()));
		if (!done)
			return false;
		if (reached_.contains(done) || !proxy_interval(*done))
			continue;
		const auto* group = window_.collectives.find(done->collective());
		const auto* ready = group ? group->ready(phase.rank()) : nullptr;
		if (!ready || !covered(window_, *done) || !covered(window_, *ready) || window_.scans_left() < 2 ||
		    !check_proxy_completion(window_, *ready, *done).overlaps)
			return false;
	}
	return true;
}

void CollectiveGraph::check_completion_skew() const {
	// Summaries include unvisited ranks. Spend only leftover scans on this optional group metric.
	for (auto& summary : *result_.diagnosis.mutable_collectives()) {
		const auto& ns = summary.sequence_namespace();
		if (!summary.has_device_complete_skew() ||
		    (ns != "nccl_v5:AllReduce" && ns != "nccl_v5:AllGather" && ns != "nccl_v5:ReduceScatter"))
			continue;
		if (result_.diagnosis.truncated() || !compatible_peers(summary))
			summary.clear_device_complete_skew();
	}
}

void CollectiveGraph::annotate() {
	std::map<Collectives::Key, v1::CollectiveSummary*> summaries;
	for (auto& summary : *result_.diagnosis.mutable_collectives()) {
		summaries.emplace(
		        Collectives::Key{summary.group_uuid(), summary.membership_epoch(), summary.sequence_namespace(),
		                         summary.sequence(), summary.attempt(),
		                         summary.has_channel() ? std::optional(summary.channel()) : std::nullopt,
		                         summary.has_segment() ? std::optional(summary.segment()) : std::nullopt,
		                         summary.interaction_id()},
		        &summary);
	}
	for (const auto& [key, gate] : gates_) {
		const auto& node = result_.diagnosis.aggregate_nodes(gate.index);
		auto& summary = *summaries.at(key.first);
		summary.add_aggregate_ids(node.aggregate_id());
		if (gate.early_proxy) {
			summary.set_incomplete(true);
			summary.clear_device_complete_skew();
			summary.add_reason_codes(kEarlyProxy);
		}
		if (!node.complete()) {
			summary.set_incomplete(true);
			summary.add_reason_codes(node.reason());
		}
	}
}

}  // namespace etrace::causality::detail
