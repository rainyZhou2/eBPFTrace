#include "analysis/collective.h"

#include <algorithm>
#include <optional>
#include <ranges>

#include "core/causality/facts.h"

namespace etrace::causality {
namespace {

bool equivalent(const v1::Operation& a, const v1::Operation& b) {
	return a.name() == b.name() && a.count() == b.count() && a.dtype() == b.dtype() &&
	       a.has_root() == b.has_root() && a.root() == b.root() && a.direction() == b.direction();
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
	    c.phase() == v1::PHASE_UNSPECIFIED) {
		group.conflict = true;
		group.invalid.push_back(&event);
		return;
	}
	if (!group.descriptor) {
		group.descriptor = &c;
		group.members = members;
	} else if (group.members != members || !equivalent(group.descriptor->operation(), c.operation()) ||
	           group.descriptor->bytes() != c.bytes()) {
		group.conflict = true;
	}
	if (!group.phases.emplace(std::make_pair(c.rank(), c.phase()), &event).second) {
		group.conflict = true;
		group.invalid.push_back(&event);
	}
	if (c.outcome() == v1::TIMED_OUT || c.outcome() == v1::CANCELLED || c.outcome() == v1::ERROR) {
		group.incomplete = true;
	}
}

bool Collectives::binds(const v1::Event& before, const v1::Event& after, const v1::Identity& resource) const {
	if (!before.has_collective() || !after.has_collective()) {
		return false;
	}
	const auto& a = before.collective();
	const auto& b = after.collective();
	auto group = groups_.find(key(a));
	if (group == groups_.end() || group->second.conflict || group->second.incomplete || key(a) != key(b) ||
	    resource.kind() != "collective_group" || resource.scope() != before.job_id() ||
	    resource.opaque_id() != a.group_uuid() || resource.generation() != a.membership_epoch() ||
	    a.phase() >= b.phase() || b.phase() < v1::TRANSFER) {
		return false;
	}
	return a.phase() >= v1::DEVICE_READY;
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
