#include "analysis/membership.h"

#include <algorithm>

#include "core/causality/evidence.h"

#include "core/causality/facts.h"
#include "platform/digest.h"

namespace etrace::causality {

void MembershipIndex::add(const v1::Event& event) {
	const auto& c = event.group_membership();
	auto& snapshot = snapshots_[{c.group_uuid(), c.epoch(), c.rank_space()}];
	if (!snapshot.header)
		snapshot.header = &c;
	const auto& header = *snapshot.header;
	if (!valid_membership_chunk(c) || c.digest() != header.digest() || c.count() != header.count() ||
	    c.chunk_count() != header.chunk_count()) {
		snapshot.issue = "membership_header_conflict";
	} else if (!snapshot.chunks.emplace(c.chunk_index(), &event).second) {
		snapshot.issue = "duplicate_membership_chunk";
	}
}

void MembershipIndex::verify() {
	for (auto& [_, snapshot] : snapshots_) {
		if (!snapshot.issue.empty())
			continue;
		const auto& header = *snapshot.header;
		if (snapshot.chunks.size() != header.chunk_count()) {
			snapshot.issue = "missing_membership_chunk";
			continue;
		}
		std::map<uint32_t, const v1::RankBinding*> local;
		std::set<uint32_t> global;
		for (const auto& [index, event] : snapshot.chunks) {
			for (const auto& binding : event->group_membership().mappings()) {
				if (!local.emplace(binding.local_rank(), &binding).second ||
				    !global.insert(binding.global_rank()).second) {
					snapshot.issue = "duplicate_rank_binding";
					break;
				}
				const auto rank = header.rank_space() == v1::RANK_LOCAL ? binding.local_rank()
				                                                        : binding.global_rank();
				snapshot.members.insert(rank);
				snapshot.bindings.emplace(rank, &binding);
			}
		}
		if (!snapshot.issue.empty())
			continue;
		if (local.size() != header.count()) {
			snapshot.issue = "membership_count_mismatch";
			continue;
		}
		v1::GroupMembership canonical;
		canonical.set_group_uuid(header.group_uuid());
		canonical.set_epoch(header.epoch());
		canonical.set_count(header.count());
		canonical.set_rank_space(header.rank_space());
		for (const auto& [rank, binding] : local)
			*canonical.add_mappings() = *binding;
		if (sha256_hex(canonical.SerializeAsString()) != header.digest())
			snapshot.issue = "membership_digest_mismatch";
		else {
			canonical.clear_group_uuid();
			canonical.clear_rank_space();
			snapshot.mapping_digest = sha256_hex(canonical.SerializeAsString());
		}
	}
}

const MembershipIndex::Snapshot* MembershipIndex::find(const v1::CollectiveActivity& c) const {
	const auto it = snapshots_.find({c.group_uuid(), c.membership_epoch(), c.rank_space()});
	return it == snapshots_.end() ? nullptr : &it->second;
}

bool MembershipIndex::Snapshot::contains(const v1::Event& event) const {
	const auto& c = event.collective();
	const auto it = bindings.find(c.rank());
	if (it == bindings.end() || !issue.empty() || c.membership_ref() != header->digest())
		return false;
	const auto& binding = *it->second;
	const auto time = time_range(start(event));
	return time && time->earliest >= binding.valid_from_ns() && time->latest < binding.valid_until_ns() &&
	       event.host_id() == binding.process().scope() && has_resource(event, binding.process()) &&
	       stable(c.device()) && key(c.device()) == key(binding.device());
}

}  // namespace etrace::causality
