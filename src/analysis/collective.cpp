#include "analysis/collective.h"

#include <algorithm>
#include <cctype>
#include <optional>
#include <ranges>
#include <string>

#include "core/causality/facts.h"

namespace etrace::causality {
namespace {

bool point_to_point(const v1::CollectiveActivity& c) {
	return c.sequence_namespace().starts_with("nccl_v5:p2p:") ||
	       c.sequence_namespace().starts_with("torch_pg:p2p:");
}

std::string canonical_collective_op(std::string_view raw) {
	std::string out;
	out.reserve(raw.size());
	for (unsigned char ch : raw) {
		if (ch == '_' || ch == '-')
			continue;
		out.push_back(static_cast<char>(std::tolower(ch)));
	}
	return out;
}

using Operation = Collectives::Operation;

Operation classify(const v1::CollectiveActivity& c) {
	if (point_to_point(c))
		return Operation::pair;
	const auto op = canonical_collective_op(c.operation().name());
	if (op == "allreduce" || op == "allgather" || op == "allgatherbase" || op == "reducescatter" ||
	    op == "reducescatterbase" || op == "barrier")
		return Operation::all;
	if (op == "broadcast" || op == "scatter")
		return Operation::from_root;
	if (op == "reduce" || op == "gather")
		return Operation::to_root;
	if (op == "alltoall" || op == "alltoallv" || op == "alltoallsingle")
		return Operation::exchange;
	if (op == "any")
		return Operation::any;
	if (op == "quorum")
		return Operation::quorum;
	return Operation::unknown;
}

bool valid_pair_size(const v1::CollectiveActivity& c) {
	const auto type = c.operation().dtype();
	uint64_t width = 0;
	if (type == "float32" || type == "int32" || type == "uint32" || type == "fp32" || type == "ncclFloat32" ||
	    type == "ncclInt32" || type == "ncclUint32")
		width = 4;
	else if (type == "float16" || type == "bfloat16" || type == "int16" || type == "uint16" ||
	         type == "ncclFloat16" || type == "ncclBfloat16")
		width = 2;
	else if (type == "float64" || type == "int64" || type == "uint64" || type == "complex64" ||
	         type == "ncclFloat64" || type == "ncclInt64" || type == "ncclUint64")
		width = 8;
	else if (type == "bool" || type == "int8" || type == "uint8" || type == "ncclInt8" || type == "ncclUint8" ||
	         type == "ncclFloat8e4m3" || type == "ncclFloat8e5m2")
		width = 1;
	else if (type == "complex128")
		width = 16;
	return width && c.bytes() && c.bytes() % width == 0 && c.bytes() / width == c.operation().count();
}

bool sender(const v1::CollectiveActivity& c, uint32_t peer) {
	return c.sequence_namespace().starts_with("torch_pg:")
	               ? c.operation().direction() == std::to_string(c.rank()) + "->" + std::to_string(peer)
	               : c.operation().name() == "Send";
}

bool valid_direction(const v1::CollectiveActivity& c, const std::set<uint32_t>& members) {
	if (!point_to_point(c))
		return true;
	const auto& op = c.operation();
	if (members.size() != 2 || op.has_root())
		return false;
	const bool torch = c.sequence_namespace().starts_with("torch_pg:");
	const auto peer = *members.begin() == c.rank() ? *members.rbegin() : *members.begin();
	const bool send = sender(c, peer);
	const auto src = send ? c.rank() : peer;
	const auto dst = send ? peer : c.rank();
	if (torch) {
		if (op.name() != "point_to_point" ||
		    op.direction() != std::to_string(src) + "->" + std::to_string(dst) ||
		    c.rank_space() == v1::RANK_LOCAL)
			return false;
	} else if ((send ? op.direction() != "send" : op.name() != "Recv" || op.direction() != "recv") ||
	           c.rank_space() == v1::RANK_GLOBAL) {
		return false;
	}
	return (!c.has_src_rank() || c.src_rank() == src) && (!c.has_dst_rank() || c.dst_rank() == dst) &&
	       (!c.has_peer_rank() || c.peer_rank() == peer) &&
	       (!c.role() || c.role() == (send ? v1::CollectiveActivity::SEND : v1::CollectiveActivity::RECV)) &&
	       c.sequence_namespace() == std::string(torch ? "torch_pg:p2p:" : "nccl_v5:p2p:") + std::to_string(src) +
	                                         ":" + std::to_string(dst);
}

v1::RankSpace effective_space(const v1::Event& e) {
	const auto& c = e.collective();
	if (e.contract_revision() || c.rank_space() || !c.membership_ref().empty())
		return c.rank_space();
	const auto& ns = c.sequence_namespace();
	if ((e.provider() == "etrace-pytorch" && (ns == "torch_pg" || ns.starts_with("torch_pg:"))) ||
	    (e.provider() == "etrace-pytorch-fr" && (ns == "torch_fr" || ns.starts_with("torch_fr:"))))
		return v1::RANK_GLOBAL;
	if (e.provider() == "etrace-nccl" && ns.starts_with("nccl_v5:"))
		return v1::RANK_LOCAL;
	return c.rank_space();
}

std::string_view mismatch(const v1::Event& first, const v1::Event& next) {
	const auto& a = first.collective();
	const auto& b = next.collective();
	const bool pair = point_to_point(a);
	if (first.provider() != next.provider())
		return "provider_mismatch";
	if (effective_space(first) != effective_space(next) || a.membership_ref() != b.membership_ref())
		return "membership_mismatch";
	if (!pair &&
	    (a.operation().name() != b.operation().name() || a.operation().direction() != b.operation().direction()))
		return "operation_mismatch";
	if (a.operation().has_root() != b.operation().has_root() || a.operation().root() != b.operation().root())
		return "root_mismatch";
	if (a.operation().dtype() != b.operation().dtype())
		return "dtype_mismatch";
	if (a.operation().count() != b.operation().count() && classify(a) != Operation::exchange)
		return "count_mismatch";
	if (a.bytes() != b.bytes() && classify(a) != Operation::exchange)
		return "byte_count_mismatch";
	if (a.attempt() != b.attempt())
		return "attempt_mismatch";
	if (a.has_quorum() != b.has_quorum() || a.quorum() != b.quorum())
		return "quorum_mismatch";
	if (a.has_ordered_channel() != b.has_ordered_channel())
		return "channel_mismatch";
	if (pair && !a.has_ordered_channel()) {
		if (a.has_channel() != b.has_channel() || a.channel() != b.channel())
			return "channel_mismatch";
		if (a.interaction_id() != b.interaction_id())
			return "interaction_mismatch";
		if (a.has_segment() != b.has_segment() || a.segment() != b.segment())
			return "segment_mismatch";
	}
	return {};
}

std::optional<Collectives::Transfer> transfer_key(const v1::Event& event) {
	const auto& c = event.collective();
	std::string_view token = c.interaction_id();
	if (token.empty() && !c.has_peer_rank()) {
		for (const auto& r : event.resources()) {
			if (r.kind() != "collective_transfer" || !stable(r))
				continue;
			if (!token.empty())
				return {};
			token = r.opaque_id();
		}
	}
	return Collectives::Transfer{c.rank(),
	                             c.has_peer_rank() ? std::optional(c.peer_rank()) : std::nullopt,
	                             c.role(),
	                             c.has_channel() ? std::optional(c.channel()) : std::nullopt,
	                             c.has_segment() ? std::optional(c.segment()) : std::nullopt,
	                             c.attempt(),
	                             token};
}

template <class Phases>
std::optional<v1::DurationBounds> skew(const Phases& phases, size_t member_count, v1::Phase desired) {
	size_t count = 0;
	std::optional<uint32_t> previous;
	std::optional<TimeRange> first;
	std::optional<TimeRange> last;
	for (const auto& [index, event] : phases) {
		if (index.second != desired) {
			continue;
		}
		if (previous == index.first)
			return {};
		previous = index.first;
		auto time = time_range(event->stamp());
		if (!time) {
			return {};
		}
		++count;
		if (!first) {
			first = last = time;
		} else {
			first->earliest = std::min(first->earliest, time->earliest);
			first->latest = std::min(first->latest, time->latest);
			last->earliest = std::max(last->earliest, time->earliest);
			last->latest = std::max(last->latest, time->latest);
		}
	}
	if (count != member_count || !first) {
		return {};
	}
	v1::DurationBounds result;
	if (count > 1) {
		result.set_lower_ns(last->earliest > first->latest ? distance(first->latest, last->earliest) : 0);
		result.set_upper_ns(distance(first->earliest, last->latest));
	} else {
		result.set_upper_ns(0);
	}
	return result;
}

}  // namespace

Collectives::Key Collectives::key(const v1::CollectiveActivity& c) {
	const bool pair = point_to_point(c);
	const auto channel = c.has_ordered_channel()   ? std::optional(c.ordered_channel())
	                     : pair && c.has_channel() ? std::optional(c.channel())
	                                               : std::nullopt;
	const auto segment =
	        pair && !c.has_ordered_channel() && c.has_segment() ? std::optional(c.segment()) : std::nullopt;
	return {c.group_uuid(),
	        c.membership_epoch(),
	        c.sequence_namespace(),
	        c.sequence(),
	        c.attempt(),
	        channel,
	        segment,
	        pair ? std::string_view(c.interaction_id()) : std::string_view{}};
}

const std::set<uint32_t>& Collectives::Group::members() const {
	return snapshot && operation != Operation::pair ? snapshot->members : inline_members;
}

const v1::Event* Collectives::Group::ready(uint32_t rank) const {
	const auto it = phases.find({rank, v1::DEVICE_READY});
	return it == phases.end() ? nullptr : it->second;
}

const Collectives::Group* Collectives::find(const v1::CollectiveActivity& activity) const {
	auto it = groups_.find(key(activity));
	return it == groups_.end() ? nullptr : &it->second;
}

void Collectives::add(const v1::Event& event, const MembershipIndex& memberships) {
	const auto& c = event.collective();
	auto& group = groups_[key(c)];
	auto reject = [&](std::string_view reason, bool conflict = true) {
		group.issues.insert(reason);
		group.conflict |= conflict;
		group.incomplete |= !conflict;
		group.invalid.push_back(&event);
	};
	if ((c.has_ordered_channel() && (!point_to_point(c) || event.provider() != "etrace-nccl")) ||
	    c.group_uuid().empty() || !c.membership_epoch() || c.sequence_namespace().empty() ||
	    c.operation().name().empty() || c.operation().dtype().empty() || !v1::Phase_IsValid(c.phase()) ||
	    c.phase() == v1::PHASE_UNSPECIFIED || !v1::Outcome_IsValid(c.outcome()) ||
	    !v1::RankSpace_IsValid(c.rank_space()) || !v1::CollectiveActivity::Role_IsValid(c.role()))
		return reject("invalid_collective_descriptor");
	if (!group.descriptor) {
		group.descriptor = &event;
		group.operation = classify(c);
		group.snapshot = c.membership_ref().empty() ? nullptr : memberships.find(c);
		group.inline_members.insert(c.members().begin(), c.members().end());
		if (group.snapshot && group.operation == Operation::pair && c.has_src_rank() && c.has_dst_rank())
			group.inline_members = {c.src_rank(), c.dst_rank()};
	} else if (const auto issue = mismatch(*group.descriptor, event); !issue.empty()) {
		return reject(issue);
	}
	if (!c.membership_ref().empty()) {
		if (!group.snapshot)
			return reject("missing_membership_chunk", false);
		if (!group.snapshot->issue.empty())
			return reject(group.snapshot->issue, group.snapshot->issue != "missing_membership_chunk");
		if (!c.members().empty() || !group.snapshot->contains(event) ||
		    (group.operation == Operation::pair &&
		     (!c.has_src_rank() || !c.has_dst_rank() || !group.snapshot->members.contains(c.src_rank()) ||
		      !group.snapshot->members.contains(c.dst_rank()))))
			return reject("rank_binding_mismatch");
	} else if (group.members().size() != static_cast<size_t>(c.members_size()) ||
	           (!std::ranges::equal(group.members(), c.members()) &&
	            group.members() != std::set<uint32_t>(c.members().begin(), c.members().end()))) {
		return reject("membership_mismatch");
	}
	if (!group.members().contains(c.rank()) ||
	    (c.operation().has_root() && !group.members().contains(c.operation().root())) ||
	    (c.has_peer_rank() && (c.peer_rank() == c.rank() || !group.members().contains(c.peer_rank()))) ||
	    !valid_direction(c, group.members()))
		return reject("invalid_rank_or_direction");
	if (point_to_point(c) && c.phase() >= v1::DEVICE_READY && !valid_pair_size(c))
		return reject("unverified_pair_size");
	const auto prior = group.phases.lower_bound({c.rank(), v1::PHASE_UNSPECIFIED});
	if (prior != group.phases.end() && prior->first.first == c.rank() &&
	    prior->second->host_id() != event.host_id())
		return reject("rank_host_mismatch");
	const auto phase = std::make_pair(c.rank(), c.phase());
	if (c.phase() == v1::TRANSFER) {
		const auto id = transfer_key(event);
		if (!id || !group.transfers.insert(*id).second)
			return reject("ambiguous_transfer");
	} else if (group.phases.contains(phase)) {
		return reject(point_to_point(c) ? "ambiguous_transfer" : "duplicate_collective_phase");
	}
	if (group.operation == Operation::exchange && c.phase() == v1::DEVICE_READY) {
		for (const auto& dst : c.exchange().sends()) {
			if (!dst.bytes() || !group.members().contains(dst.rank()) ||
			    !group.exchange[dst.rank()].emplace(c.rank(), dst.bytes()).second)
				return reject("invalid_exchange_matrix");
		}
	}
	group.phases.emplace(phase, &event);
	if (c.phase() == v1::DEVICE_READY)
		group.arrivals[c.rank()] = &event;
	else if (c.phase() == v1::HOST_ARRIVAL)
		group.arrivals.try_emplace(c.rank(), &event);
	if ((c.outcome() == v1::TIMED_OUT || c.outcome() == v1::CANCELLED || c.outcome() == v1::ERROR) &&
	    group.operation != Operation::any && group.operation != Operation::quorum) {
		group.incomplete = true;
		group.issues.insert("failed_collective_attempt");
	}
}

std::vector<const v1::Event*> Collectives::predecessors(const v1::Event& event, bool include_peers, bool& truncated,
                                                        size_t limit) const {
	const auto& c = event.collective();
	const auto* group = find(c);
	if (!group || group->conflict || group->incomplete)
		return {};
	if (c.phase() == v1::DEVICE_COMPLETE &&
	    (group->operation == Operation::any || group->operation == Operation::quorum))
		return {};
	std::vector<const v1::Event*> result;
	auto append = [&](const v1::Event* parent) {
		if (result.size() >= limit) {
			truncated = true;
			return false;
		}
		result.push_back(parent);
		return true;
	};
	for (const auto phase : {v1::TRANSFER, v1::DEVICE_READY, v1::HOST_ARRIVAL}) {
		if (phase >= c.phase())
			continue;
		const auto [begin, end] = group->phases.equal_range({c.rank(), phase});
		for (auto it = begin; it != end; ++it)
			if (!append(it->second))
				return result;
		if (!result.empty())
			break;
	}
	if (!include_peers || (c.phase() != v1::TRANSFER && c.phase() != v1::DEVICE_COMPLETE))
		return result;
	if (group->operation == Operation::pair) {
		const auto peer =
		        *group->members().begin() == c.rank() ? *group->members().rbegin() : *group->members().begin();
		if (!sender(c, peer) && group->ready(peer))
			append(group->ready(peer));
		return result;
	}
	if (c.phase() == v1::TRANSFER || (group->operation == Operation::all && !group->ready(c.rank()))) {
		if (c.has_peer_rank()) {
			auto it = group->arrivals.find(c.peer_rank());
			if (it != group->arrivals.end())
				append(it->second);
		} else {
			constexpr size_t context_limit = 128;
			limit = std::min(limit, context_limit);
			for (const auto& [rank, arrival] : group->arrivals)
				if (rank != c.rank() && !append(arrival))
					break;
		}
	}
	return result;
}

bool Collectives::bridge(const v1::Event& before, const v1::Event& after, const v1::Identity& r,
                         const std::vector<std::string>& trusted) const {
	const auto& a = before.collective();
	const auto& b = after.collective();
	if (before.provider() != "etrace-pytorch" || after.provider() != "etrace-nccl" ||
	    a.phase() != v1::HOST_ARRIVAL || b.phase() != v1::HOST_ARRIVAL || a.rank_space() != v1::RANK_GLOBAL ||
	    b.rank_space() != v1::RANK_LOCAL || a.bridge_id().empty() || a.bridge_id() != b.bridge_id() ||
	    r.opaque_id() != a.bridge_id() || r.scope() != before.job_id() || r.generation() != a.membership_epoch() ||
	    a.membership_epoch() != b.membership_epoch() || before.host_id() != after.host_id() ||
	    !before.has_execution_scope() || !after.has_execution_scope() ||
	    causality::key(before.execution_scope().process()) != causality::key(after.execution_scope().process()) ||
	    a.attempt() != b.attempt() || a.operation().count() != b.operation().count() || a.bytes() != b.bytes() ||
	    !valid_pair_size(a) || !valid_pair_size(b) || point_to_point(a) != point_to_point(b) ||
	    (!point_to_point(a) &&
	     canonical_collective_op(a.operation().name()) != canonical_collective_op(b.operation().name())) ||
	    !b.operation().dtype().starts_with("nccl") ||
	    canonical_collective_op(a.operation().dtype()) !=
	            canonical_collective_op(b.operation().dtype()).substr(4) ||
	    a.operation().has_root() != b.operation().has_root())
		return false;
	const auto* left = find(a);
	const auto* right = find(b);
	for (auto* g : {left, right}) {
		if (!g || g->conflict || g->incomplete || !g->snapshot || !g->snapshot->issue.empty() ||
		    std::ranges::find(trusted, g->snapshot->header->digest()) == trusted.end())
			return false;
	}
	const auto& snapshot = *left->snapshot;
	if (snapshot.mapping_digest.empty() || snapshot.mapping_digest != right->snapshot->mapping_digest ||
	    !snapshot.contains(before) || !right->snapshot->contains(after))
		return false;
	if (point_to_point(a) &&
	    (snapshot.bindings.at(a.src_rank())->local_rank() != b.src_rank() ||
	     snapshot.bindings.at(a.dst_rank())->local_rank() != b.dst_rank() || a.role() != b.role()))
		return false;
	const auto& actor = *snapshot.bindings.at(a.rank());
	return actor.local_rank() == b.rank() &&
	       causality::key(actor.process()) == causality::key(before.execution_scope().process()) &&
	       (!a.operation().has_root() ||
	        snapshot.bindings.at(a.operation().root())->local_rank() == b.operation().root());
}

bool Collectives::binds(const v1::Event& before, const v1::Event& after, const v1::Identity& resource) const {
	if (!before.has_collective() || !after.has_collective())
		return false;
	const auto& a = before.collective();
	const auto& b = after.collective();
	const auto* group = find(a);
	if (!group || group->conflict || group->incomplete || key(a) != key(b) || resource.scope() != before.job_id() ||
	    a.phase() >= b.phase() || resource.generation() != a.membership_epoch())
		return false;
	const bool pair = group->operation == Operation::pair;
	if (a.rank() != b.rank() && pair) {
		if (!sender(a, b.rank()) || sender(b, a.rank()) || a.phase() != v1::DEVICE_READY ||
		    b.phase() < v1::TRANSFER || (b.phase() == v1::DEVICE_COMPLETE && b.outcome() != v1::SATISFIED) ||
		    !a.operation().count() || !a.bytes())
			return false;
	}
	if (resource.kind() == "collective_transfer")
		return a.rank() != b.rank() && a.phase() == v1::DEVICE_READY && b.phase() >= v1::TRANSFER &&
		       (!b.has_peer_rank() || b.peer_rank() == a.rank()) &&
		       (!b.has_src_rank() || b.src_rank() == a.rank()) &&
		       (!b.has_dst_rank() || b.dst_rank() == b.rank()) && b.role() != v1::CollectiveActivity::SEND;
	if (resource.kind() != "collective_group" || resource.opaque_id() != a.group_uuid())
		return false;
	if (a.rank() == b.rank())
		return before.host_id() == after.host_id() && a.phase() != v1::ENQUEUED;
	return pair;
}

void Collectives::report(v1::Diagnosis& diagnosis, const std::set<const v1::Event*>& reached,
                         const std::map<EventKey, const v1::Event*>& events, size_t scan_budget) const {
	std::map<Key, v1::CollectiveSummary*> reports;
	for (const auto& [index, group] : groups_) {
		if (!std::ranges::any_of(group.phases,
		                         [&](const auto& phase) { return reached.contains(phase.second); }) &&
		    !std::ranges::any_of(group.invalid, [&](const auto* event) { return reached.contains(event); })) {
			continue;
		}
		auto* report = diagnosis.add_collectives();
		reports.emplace(index, report);
		const auto& [group_id, epoch, sequence_namespace, sequence, attempt, channel, segment, interaction] =
		        index;
		report->set_attempt(attempt);
		if (channel)
			report->set_channel(*channel);
		if (segment)
			report->set_segment(*segment);
		if (!interaction.empty())
			report->set_interaction_id(std::string(interaction));
		report->set_group_uuid(std::string(group_id));
		report->set_membership_epoch(epoch);
		report->set_sequence_namespace(std::string(sequence_namespace));
		report->set_sequence(sequence);
		report->set_descriptor_conflict(group.conflict);
		report->set_incomplete(group.incomplete);
		for (const auto reason : group.issues)
			report->add_reason_codes(std::string(reason));
		std::set<uint32_t> observed;
		for (const auto& [phase_id, event] : group.phases) {
			const auto [rank, phase] = phase_id;
			observed.insert(rank);
			auto* item = report->add_phases();
			item->set_rank(rank);
			item->set_phase(phase);
			*item->mutable_evidence() = event->id();
		}
		if (group.members().size() > observed.size()) {
			if (group.members().size() > scan_budget) {
				diagnosis.set_truncated(true);
				report->set_incomplete(true);
				report->add_reason_codes("collective_report_budget_exhausted");
			} else {
				scan_budget -= group.members().size();
				for (auto rank : group.members())
					if (!observed.contains(rank))
						report->add_missing_ranks(rank);
			}
		}
		if (group.operation == Operation::pair && !report->missing_ranks().empty()) {
			report->set_incomplete(true);
			report->add_reason_codes("unmatched_p2p_attempt");
		}
		if (!group.conflict) {
			if (auto value = skew(group.phases, group.members().size(), v1::HOST_ARRIVAL)) {
				*report->mutable_host_arrival_skew() = *value;
			}
			if (auto value = skew(group.phases, group.members().size(), v1::DEVICE_READY)) {
				*report->mutable_device_ready_skew() = *value;
			}
			if (auto value = skew(group.phases, group.members().size(), v1::TRANSFER)) {
				*report->mutable_transfer_skew() = *value;
			}
			if (auto value = skew(group.phases, group.members().size(), v1::DEVICE_COMPLETE)) {
				*report->mutable_device_complete_skew() = *value;
			}
		}
	}
	for (const auto& edge : diagnosis.edges()) {
		if (edge.grade() != v1::SEMANTIC || edge.relation() != v1::COLLECTIVE_PHASE) {
			continue;
		}
		const auto* before = events.at(causality::key(edge.prerequisite()));
		const auto* after = events.at(causality::key(edge.dependent()));
		if (before->provider() == after->provider() &&
		    before->collective().rank() != after->collective().rank()) {
			*reports.at(key(after->collective()))->add_propagation() = edge;
		}
	}
}

}  // namespace etrace::causality
