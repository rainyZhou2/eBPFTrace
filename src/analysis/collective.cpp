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

bool all_contributors_barrier_op(std::string_view op) {
	return op == "allreduce" || op == "allgather" || op == "allgatherbase" || op == "reducescatter" ||
	       op == "reducescatterbase" || op == "alltoall" || op == "alltoallv" || op == "barrier";
}

bool root_to_all_barrier_op(std::string_view op) {
	return op == "broadcast" || op == "scatter";
}

bool all_to_root_barrier_op(std::string_view op) {
	return op == "reduce" || op == "gather";
}

bool valid_direction(const v1::CollectiveActivity& c, const std::set<uint32_t>& members) {
	if (!point_to_point(c)) {
		return true;
	}
	const auto& op = c.operation();
	const bool send = op.name() == "Send" && op.direction() == "send";
	const bool receive = op.name() == "Recv" && op.direction() == "recv";
	if (members.size() != 2 || op.has_root() || (!send && !receive)) {
		return false;
	}
	const auto peer = *members.begin() == c.rank() ? *members.rbegin() : *members.begin();
	return c.sequence_namespace() ==
	       "nccl_v5:p2p:" + std::to_string(send ? c.rank() : peer) + ":" + std::to_string(send ? peer : c.rank());
}

bool equivalent(const v1::CollectiveActivity& left, const v1::CollectiveActivity& right) {
	const auto& a = left.operation();
	const auto& b = right.operation();
	return (point_to_point(left) || (a.name() == b.name() && a.direction() == b.direction())) &&
	       a.count() == b.count() && a.dtype() == b.dtype() && a.has_root() == b.has_root() &&
	       a.root() == b.root() && left.bytes() == right.bytes();
}

template <class Phases>
std::optional<v1::DurationBounds> skew(const Phases& phases, size_t member_count, v1::Phase desired) {
	size_t count = 0;
	std::optional<TimeRange> first;
	std::optional<TimeRange> last;
	for (const auto& [index, event] : phases) {
		if (index.second != desired) {
			continue;
		}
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
	return {c.group_uuid(), c.membership_epoch(), c.sequence_namespace(), c.sequence()};
}

void Collectives::add(const v1::Event& event) {
	const auto& c = event.collective();
	auto& group = groups_[key(c)];
	const std::set<uint32_t> members(c.members().begin(), c.members().end());
	if (c.group_uuid().empty() || c.membership_epoch() == 0 || c.sequence_namespace().empty() ||
	    c.operation().name().empty() || c.operation().dtype().empty() || !members.contains(c.rank()) ||
	    members.size() != static_cast<size_t>(c.members_size()) ||
	    (c.operation().has_root() && !members.contains(c.operation().root())) || !v1::Phase_IsValid(c.phase()) ||
	    c.phase() == v1::PHASE_UNSPECIFIED || !valid_direction(c, members) || !v1::Outcome_IsValid(c.outcome())) {
		group.conflict = true;
		group.invalid.push_back(&event);
		return;
	}
	if (!group.descriptor) {
		group.descriptor = &c;
		group.members = members;
	} else if (group.members != members || !equivalent(*group.descriptor, c)) {
		group.conflict = true;
	}
	if (!group.phases.emplace(std::make_pair(c.rank(), c.phase()), &event).second) {
		group.conflict = true;
		group.invalid.push_back(&event);
	}
	if (c.phase() == v1::DEVICE_READY) {
		group.arrivals[c.rank()] = &event;
	} else if (c.phase() == v1::HOST_ARRIVAL) {
		group.arrivals.try_emplace(c.rank(), &event);
	}
	if (c.outcome() == v1::TIMED_OUT || c.outcome() == v1::CANCELLED || c.outcome() == v1::ERROR) {
		group.incomplete = true;
	}
}

std::vector<const v1::Event*> Collectives::barrier_evidence(const v1::Event& after) const {
	if (!after.has_collective()) {
		return {};
	}
	const auto& b = after.collective();
	if (b.phase() != v1::DEVICE_COMPLETE || b.outcome() != v1::SATISFIED || point_to_point(b)) {
		return {};
	}
	const auto it = groups_.find(key(b));
	if (it == groups_.end() || it->second.conflict || it->second.incomplete || !it->second.descriptor ||
	    it->second.members.size() < 2 || !it->second.members.contains(b.rank())) {
		return {};
	}
	const auto& group = it->second;
	const auto op = canonical_collective_op(b.operation().name());
	std::vector<const v1::Event*> required;
	auto require_ready = [&](uint32_t rank) -> bool {
		const auto found = group.phases.find({rank, v1::DEVICE_READY});
		if (found == group.phases.end()) {
			return false;
		}
		required.push_back(found->second);
		return true;
	};
	if (all_contributors_barrier_op(op)) {
		required.reserve(group.members.size());
		for (uint32_t member : group.members) {
			if (!require_ready(member)) {
				return {};
			}
		}
		return required;
	}
	if (root_to_all_barrier_op(op)) {
		if (!b.operation().has_root()) {
			return {};
		}
		const uint32_t root = b.operation().root();
		if (b.rank() == root) {
			return {};
		}
		if (!require_ready(b.rank()) || !require_ready(root)) {
			return {};
		}
		return required;
	}
	if (all_to_root_barrier_op(op)) {
		if (!b.operation().has_root() || b.rank() != b.operation().root()) {
			return {};
		}
		required.reserve(group.members.size());
		for (uint32_t member : group.members) {
			if (!require_ready(member)) {
				return {};
			}
		}
		return required;
	}
	return {};
}

bool Collectives::barrier_binds(const v1::Event& before, const v1::Event& after) const {
	if (!before.has_collective() || !after.has_collective()) {
		return false;
	}
	const auto& a = before.collective();
	const auto& b = after.collective();
	if (a.rank() == b.rank() || a.phase() != v1::DEVICE_READY || key(a) != key(b)) {
		return false;
	}
	const auto required = barrier_evidence(after);
	return std::ranges::any_of(required, [&](const v1::Event* ev) {
		return ev == &before || causality::key(ev->id()) == causality::key(before.id());
	});
}

std::vector<const v1::Event*> Collectives::predecessors(const v1::Event& event, bool include_peers,
                                                        bool& truncated) const {
	const auto& c = event.collective();
	auto group = groups_.find(key(c));
	if (group == groups_.end() || group->second.conflict || group->second.incomplete) {
		return {};
	}
	std::vector<const v1::Event*> result;
	const auto& phases = group->second.phases;
	for (const auto phase : {v1::TRANSFER, v1::DEVICE_READY, v1::HOST_ARRIVAL}) {
		if (phase >= c.phase()) {
			continue;
		}
		auto found = phases.find({c.rank(), phase});
		if (found != phases.end()) {
			result.push_back(found->second);
			break;
		}
	}
	if (include_peers && c.phase() >= v1::TRANSFER) {
		const auto required = barrier_evidence(event);
		if (!required.empty()) {
			for (const auto* ready : required) {
				if (ready->collective().rank() == c.rank()) {
					continue;
				}
				if (result.size() >= 16) {
					truncated = true;
					break;
				}
				result.push_back(ready);
			}
			return result;
		}
		for (const auto& [rank, arrival] : group->second.arrivals) {
			if (rank == c.rank()) {
				continue;
			}
			if (result.size() >= 16) {
				truncated = true;
				break;
			}
			result.push_back(arrival);
		}
	}
	return result;
}

bool Collectives::binds(const v1::Event& before, const v1::Event& after, const v1::Identity& resource) const {
	if (!before.has_collective() || !after.has_collective()) {
		return false;
	}
	const auto& a = before.collective();
	const auto& b = after.collective();
	auto group = groups_.find(key(a));
	if (group == groups_.end() || group->second.conflict || group->second.incomplete || key(a) != key(b) ||
	    resource.scope() != before.job_id() || a.phase() >= b.phase()) {
		return false;
	}
	if (resource.kind() == "collective_transfer") {
		return resource.generation() == a.membership_epoch() && a.rank() != b.rank() &&
		       a.phase() == v1::DEVICE_READY && b.phase() >= v1::TRANSFER;
	}
	if (resource.kind() != "collective_group" || resource.opaque_id() != a.group_uuid() ||
	    resource.generation() != a.membership_epoch()) {
		return false;
	}
	if (a.rank() == b.rank()) {
		return before.host_id() == after.host_id() && a.phase() != v1::ENQUEUED;
	}
	if (b.phase() == v1::DEVICE_COMPLETE) {
		return barrier_binds(before, after);
	}
	return a.phase() >= v1::DEVICE_READY && b.phase() >= v1::TRANSFER;
}

void Collectives::report(v1::Diagnosis& diagnosis, const std::set<const v1::Event*>& reached,
                         const std::map<EventKey, const v1::Event*>& events) const {
	std::map<Key, v1::CollectiveSummary*> reports;
	for (const auto& [index, group] : groups_) {
		if (!std::ranges::any_of(group.phases,
		                         [&](const auto& phase) { return reached.contains(phase.second); }) &&
		    !std::ranges::any_of(group.invalid, [&](const auto* event) { return reached.contains(event); })) {
			continue;
		}
		auto* report = diagnosis.add_collectives();
		reports.emplace(index, report);
		const auto& [group_id, epoch, sequence_namespace, sequence] = index;
		report->set_group_uuid(std::string(group_id));
		report->set_membership_epoch(epoch);
		report->set_sequence_namespace(std::string(sequence_namespace));
		report->set_sequence(sequence);
		report->set_descriptor_conflict(group.conflict);
		report->set_incomplete(group.incomplete);
		std::set<uint32_t> observed;
		for (const auto& [phase_id, event] : group.phases) {
			const auto [rank, phase] = phase_id;
			observed.insert(rank);
			auto* item = report->add_phases();
			item->set_rank(rank);
			item->set_phase(phase);
			*item->mutable_evidence() = event->id();
		}
		for (auto rank : group.members) {
			if (!observed.contains(rank)) {
				report->add_missing_ranks(rank);
			}
		}
		if (!group.conflict) {
			if (auto value = skew(group.phases, group.members.size(), v1::HOST_ARRIVAL)) {
				*report->mutable_host_arrival_skew() = *value;
			}
			if (auto value = skew(group.phases, group.members.size(), v1::DEVICE_READY)) {
				*report->mutable_device_ready_skew() = *value;
			}
			if (auto value = skew(group.phases, group.members.size(), v1::TRANSFER)) {
				*report->mutable_transfer_skew() = *value;
			}
			if (auto value = skew(group.phases, group.members.size(), v1::DEVICE_COMPLETE)) {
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
		if (before->collective().rank() != after->collective().rank()) {
			*reports.at(key(after->collective()))->add_propagation() = edge;
		}
	}
}

}  // namespace etrace::causality
