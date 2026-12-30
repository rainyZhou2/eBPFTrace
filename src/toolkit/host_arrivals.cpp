#include "toolkit/host_arrivals.h"

#include <algorithm>
#include <nlohmann/json.hpp>

namespace etrace::toolkit {
namespace {
namespace f = causality::v1;
using Json = nlohmann::json;
using Group = causality::Collectives::Group;
constexpr size_t max_entries = 16384, max_bytes = 8 << 20, max_rounds = 128;

bool bound(const RunInventory& run, const Member& member, const archive::v1::CaptureMetadata& meta,
           const f::Event& event) {
	const auto& scope = event.execution_scope();
	const auto& c = event.collective();
	return meta.has_rank() && meta.rank() == member.rank && meta.inventory_digest() == run.digest &&
	       !member.boot_id.empty() && scope.host_boot_id() == member.boot_id && meta.boot_id() == member.boot_id &&
	       meta.target_pid() && scope.host_tgid() == meta.target_pid() && scope.process().generation() &&
	       scope.pid_namespace() && meta.scope() == "pidns:" + std::to_string(scope.pid_namespace()) &&
	       std::to_string(scope.process().generation()) == meta.process_generation() &&
	       event.host_id() == member.host_id && event.job_id() == run.job_id && c.rank() == member.rank &&
	       c.rank_space() == f::RANK_GLOBAL && c.group_uuid() == run.group_uuid &&
	       std::to_string(c.membership_epoch()) == run.membership_epoch &&
	       (event.provider() == "etrace-pytorch" || event.provider() == "etrace-nccl") &&
	       (c.outcome() == f::OUTCOME_UNSPECIFIED || c.outcome() == f::SATISFIED);
}

void order(Json& row, const Group& group) {
	int64_t lower = INT64_MIN;
	for (const auto& [_, event] : group.arrivals)
		lower = std::max(lower, causality::time_range(event->stamp())->earliest);
	std::vector<uint32_t> candidates;
	int64_t runner_up = INT64_MIN;
	for (const auto& [rank, event] : group.arrivals) {
		const auto upper = causality::time_range(event->stamp())->latest;
		if (upper >= lower)
			candidates.push_back(rank);
		else
			runner_up = std::max(runner_up, upper);
	}
	row["candidates"] = candidates;
	if (candidates.size() != 1) {
		row["status"] = "ambiguous";
		return;
	}
	const auto& winner = *group.arrivals.at(candidates.front());
	row["status"] = "unique";
	row["latest_rank"] = candidates.front();
	row["host_id"] = winner.host_id();
	row["minimum_lead_ns"] = causality::distance(runner_up, lower);
	row["evidence"] = {{"source", winner.id().source_instance()}, {"sequence", winner.id().sequence()}};
}
}  // namespace

void HostArrivals::observe(const RunInventory& run, const Member& member, const archive::v1::CaptureMetadata& meta,
                           const f::Event& event, bool clock_covered, uint64_t error) {
	if (limited_ || event.collective().phase() != f::HOST_ARRIVAL)
		return;
	// PagedFacts independently rejects conflicting bytes for a repeated EventId.
	if (seen_.contains(causality::key(event.id())))
		return;
	const auto size = event.ByteSizeLong();
	if (events_.size() >= max_entries || size > max_bytes - bytes_) {
		limited_ = true;
		return;
	}
	bytes_ += size;
	auto& saved = events_.emplace_back(event);
	seen_.insert(causality::key(saved.id()));
	const auto& c = saved.collective();
	auto& round = rounds_[causality::Collectives::key(c)];
	if (rounds_.size() > max_rounds) {
		limited_ = true;
		return;
	}
	round.descriptor = &c;
	auto& stamp = *saved.mutable_stamp();
	if (!clock_covered || !stamp.has_uncertainty_ns() || !bound(run, member, meta, saved)) {
		round.incomplete = true;
		return;
	}
	stamp.set_uncertainty_ns(std::max(error, stamp.uncertainty_ns()));
	const auto range = causality::time_range(stamp);
	if (!range || range->earliest <= 0 || c.sequence_namespace().size() > 128 ||
	    c.operation().name().size() > 128) {
		round.incomplete = true;
		return;
	}
	groups_.add(saved, {});
}

Json HostArrivals::report(const RunInventory& run, const std::set<std::string>& gaps) const {
	if (limited_)
		return Json::array({{{"status", "incomplete"}, {"reason", "host_arrival_limit"}}});
	Json rows = Json::array();
	const bool blocked = std::ranges::any_of(gaps, [](const auto& gap) {
		return gap == "source_sequence_gap" || gap == "fact_delivery_loss" || gap == "fact_coverage_gap" ||
		       gap == "missing_ranks" || gap == "capture_interrupted" || gap == "unverified_membership" ||
		       gap == "target_identity_lost" || gap == "clock_evidence_incomplete";
	});
	for (const auto& [_, round] : rounds_) {
		const auto& c = *round.descriptor;
		Json row{{"status", "incomplete"}, {"sequence", c.sequence()}, {"attempt", c.attempt()}};
		if (c.sequence_namespace().size() <= 128)
			row["sequence_namespace"] = c.sequence_namespace();
		const auto* group = groups_.find(c);
		if (blocked)
			row["reason"] = "capture_gap";
		else if (round.incomplete || !group)
			row["reason"] = "unverified_arrival";
		else if (group->conflict || group->incomplete)
			row["reason"] = "conflicting_or_incomplete_collective";
		else if (group->operation != causality::Collectives::Operation::all || run.expected.size() < 2)
			row["reason"] = "unsupported_collective";
		else if (group->arrivals.size() != run.expected.size() || group->members() != run.expected)
			row["reason"] = "incomplete_membership";
		else
			order(row, *group);
		rows.push_back(std::move(row));
	}
	return rows;
}
}  // namespace etrace::toolkit
