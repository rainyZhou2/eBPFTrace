#include "toolkit/merge_revision.h"

#include <algorithm>
#include <map>

#include "platform/hex.h"
#include "recorder/validate.h"
#include "toolkit/coverage_receipt.h"
#include "toolkit/replay_service.h"

namespace etrace::toolkit {
namespace {
namespace pb = recorder::pb;
using Members = std::map<uint32_t, const pb::Member*>;

Members prior_members(const pb::RunInventory& previous, const pb::RunInventory& current,
                      const pb::MergeProvenance& parent) {
	if (previous.tenant() != current.tenant() || previous.job_id() != current.job_id() ||
	    previous.run_id() != current.run_id() || previous.inventory_digest() != current.inventory_digest() ||
	    previous.group_uuid() != current.group_uuid() ||
	    previous.membership_epoch() != current.membership_epoch() ||
	    !std::ranges::equal(previous.expected_ranks(), current.expected_ranks()) || previous.members().empty() ||
	    parent.parent_digests_size() != previous.members_size() + (parent.revision() > 1) ||
	    (parent.revision() > 1 && parent.parent_digests(previous.members_size()) != parent.previous_archive_id()))
		throw InvalidInput("previous inventory or parent scope mismatch");
	Members members;
	int missing = 0;
	int present = 0;
	for (auto rank : previous.expected_ranks()) {
		if (present < previous.members_size() && previous.members(present).rank() == rank) {
			const auto& member = previous.members(present);
			if (parent.parent_digests(present++) != member.archive_digest())
				throw InvalidInput("previous rank digest mismatch");
			members.emplace(rank, &member);
		} else if (missing >= parent.missing_ranks_size() || parent.missing_ranks(missing++) != rank) {
			throw InvalidInput("inconsistent previous rank inventory");
		}
	}
	if (present != previous.members_size() || missing != parent.missing_ranks_size())
		throw InvalidInput("unexpected previous rank");
	return members;
}

bool same_binding(const pb::Member& old, const pb::Member& next) {
	return old.host_id() == next.host_id() && old.boot_id() == next.boot_id() &&
	       old.process_generation() == next.process_generation() && old.device() == next.device() &&
	       old.generation() == next.generation() && old.authorization_ref() == next.authorization_ref();
}
}  // namespace

recorder::pb::OfflinePages bind_revision(const PreviousMerge& previous, const causality::SolveBudget& budget,
                                         const pb::RunInventory& inventory, const CoverageReceipt* receipt,
                                         pb::MergeProvenance& next, pb::CaptureMetadata& meta) {
	if (previous.file.empty() && previous.archive_id.empty()) {
		next.set_revision(1);
		meta.set_revision(1);
		return {};
	}
	if (previous.file.empty() || !is_lower_hex(previous.archive_id, 64))
		throw InvalidInput("supply a previous merge and its pinned archive_id");
	recorder::ArchiveReader reader(previous.file, [&] { checkpoint(budget); });
	const auto& old = reader.metadata();
	if (reader.id() != previous.archive_id || old.host_id() != "merged" || old.boot_id() != "offline" ||
	    old.scope() != "derived" || old.session_id() != inventory.inventory_digest() ||
	    old.revision() == UINT64_MAX || !reader.unknown_kinds().empty())
		throw InvalidInput("invalid previous merge identity or version");
	pb::RunInventory prior;
	pb::MergeProvenance parent;
	bool have_inventory = false, have_provenance = false;
	for (const auto& f : reader.index().frames()) {
		checkpoint(budget);
		if (f.kind() == pb::RUN_INVENTORY) {
			if (have_inventory)
				throw InvalidInput("duplicate previous inventory");
			recorder::validation::parse(prior, reader.read(f.ordinal()));
			have_inventory = true;
		} else if (f.kind() == pb::MERGE_PROVENANCE) {
			if (have_provenance)
				throw InvalidInput("duplicate previous provenance");
			recorder::validation::parse(parent, reader.read(f.ordinal()));
			have_provenance = true;
		}
	}
	if (!have_inventory || !have_provenance || parent.cutoff_ns() <= 0 || parent.cutoff_ns() > next.cutoff_ns())
		throw InvalidInput("invalid previous merge cutoff or missing provenance");
	if (parent.has_coverage() &&
	    (!next.has_coverage() || parent.coverage().observer() != next.coverage().observer() ||
	     parent.coverage().received_cutoff_ns() > next.coverage().received_cutoff_ns()))
		throw InvalidInput("receipt authority changed or cutoff regressed");
	if (parent.coverage().has_authority()) {
		const auto& prior_cut = parent.coverage().authority();
		const auto& next_cut = next.coverage().authority();
		if (prior_cut.membership_ref() != next_cut.membership_ref() ||
		    prior_cut.ownership_ref() != next_cut.ownership_ref() ||
		    prior_cut.begin_ns() != next_cut.begin_ns() || prior_cut.end_ns() != next_cut.end_ns())
			throw InvalidInput("cannot drop or replace the authority scope of a prior cut");
	}
	auto members = prior_members(prior, inventory, parent);
	for (const auto& m : inventory.members()) {
		auto it = members.find(m.rank());
		if (it == members.end()) {
			next.add_revised_ranks(m.rank());
			continue;
		}
		if (!same_binding(*it->second, m))
			throw InvalidInput("rank generation changed since previous merge");
		if (it->second->archive_digest() != m.archive_digest()) {
			if (!receipt || !receipt->declares(m.rank()) ||
			    next.coverage().received_cutoff_ns() <= parent.coverage().received_cutoff_ns())
				throw InvalidInput("replacing an existing rank requires a newer receipt");
			next.add_revised_ranks(m.rank());
		}
		members.erase(it);
	}
	if (!members.empty())
		throw InvalidInput("previously collected rank missing");
	next.set_receipt_changed(parent.coverage().receipt_sha256() != next.coverage().receipt_sha256());
	if (next.revised_ranks().empty() && !next.receipt_changed())
		throw InvalidInput("unchanged merge inputs");
	next.set_revision(std::max<uint64_t>(1, old.revision()) + 1);
	next.set_previous_archive_id(reader.id());
	next.add_parent_digests(reader.id());
	meta.set_revision(next.revision());
	meta.add_parent_digests(reader.id());
	if (next.receipt_changed())
		return {};
	return std::move(*parent.mutable_pages());
}
}  // namespace etrace::toolkit
