#include "causality/partition/collective_reduction.h"

#include <algorithm>
#include <format>
#include <map>
#include <set>
#include <tuple>

#include "causality/solver_policy.h"
#include "platform/digest.h"
#include "platform/hex.h"

namespace etrace::causality::partition {
namespace {
using Member = v1::AggregateNode::Member;
using RankedTime = std::pair<int64_t, uint32_t>;
using Times = std::vector<RankedTime>;
constexpr size_t page_limit = 256;

struct Bounds {
	Times lower, upper;
};

Times merge_times(const Times& a, const Times& b, size_t count, bool descending) {
	Times result;
	auto i = a.begin(), j = b.begin();
	while (result.size() < count && (i != a.end() || j != b.end())) {
		if (j == b.end() || (i != a.end() && (descending ? *i > *j : *i < *j)))
			result.push_back(*i++);
		else
			result.push_back(*j++);
	}
	return result;
}

void trim(Times& times, size_t keep, bool descending) {
	const auto n = std::min(keep, times.size());
	if (descending)
		std::partial_sort(times.begin(), times.begin() + n, times.end(), std::greater<>{});
	else
		std::partial_sort(times.begin(), times.begin() + n, times.end());
	times.resize(n);
}

Status check_partitions(const v1::AggregateNode& node, const SolveBudget& budget) {
	if (!node.partitions_size())
		return node.partition_digest().empty() ? Status::ok : Status::mismatch;
	if (node.partitions_size() > static_cast<int>(max_shards))
		return Status::incomplete;
	size_t offset = 0;
	std::vector<std::string> level;
	for (const auto& page : node.partitions()) {
		if (budget.interrupted())
			return Status::interrupted;
		if (page.offset() != offset || !page.count() || page.count() > page_limit ||
		    page.count() > static_cast<size_t>(node.members_size()) - offset || !page.missing_ranks().empty())
			return Status::mismatch;
		v1::AggregateNode proof;
		proof.set_aggregate_id(node.aggregate_id());
		for (uint32_t i = 0; i < page.count(); ++i)
			*proof.add_members() = node.members(static_cast<int>(offset++));
		*proof.add_partitions() = page;
		proof.mutable_partitions(0)->clear_input_digest();
		if (sha256_hex(proof.SerializeAsString()) != page.input_digest())
			return Status::mismatch;
		level.push_back(page.input_digest());
	}
	if (offset != static_cast<size_t>(node.members_size()))
		return Status::incomplete;
	while (level.size() > 1) {
		std::vector<std::string> parents;
		for (size_t i = 0; i < level.size(); i += 2)
			parents.push_back(i + 1 == level.size() ? std::move(level[i])
			                                        : sha256_hex(level[i] + level[i + 1]));
		level = std::move(parents);
	}
	return level.front() == node.partition_digest() ? Status::ok : Status::mismatch;
}

bool valid_predicate(const ReadinessPlan& plan) {
	switch (plan.predicate) {
		case v1::ALL:
			return !plan.quorum;
		case v1::ANY:
			return plan.quorum == 1;
		case v1::QUORUM:
			return plan.quorum && plan.quorum <= plan.required.size();
		default:
			return false;
	}
}
}  // namespace

Readiness reduce_readiness(const ReadinessPlan& plan, size_t pages, const ReadinessReader& read,
                           const SolveBudget& budget) {
	const size_t n = plan.required.size();
	if (budget.interrupted())
		return {Status::interrupted};
	if (plan.truncated || n > budget.max_events || n > budget.max_edges || pages > max_shards)
		return {Status::incomplete};
	if (!read || !n || !pages || pages > n || n > pages * page_limit || !plan.generation ||
	    !is_lower_hex(plan.cut_digest, 64) || !valid_predicate(plan) || !std::ranges::is_sorted(plan.required) ||
	    std::ranges::adjacent_find(plan.required) != plan.required.end())
		return {Status::invalid_plan};
	const bool all = plan.predicate == v1::ALL;
	const size_t keep = all ? 2 : plan.quorum;
	size_t bytes_left = budget.max_input_bytes;
	std::vector<Member> receipts(n);
	std::vector<Bounds> level;
	std::set<EventKey> seen;
	size_t received = 0;
	bool exact = true;
	for (size_t i = 0; i < pages; ++i) {
		if (budget.interrupted())
			return {Status::interrupted};
		auto page = read(i);
		if (page.members.empty() || page.members.size() > page_limit || page.offset >= n ||
		    page.members.size() > n - page.offset || page.generation != plan.generation ||
		    page.cut_digest != plan.cut_digest)
			return {Status::invalid_plan};
		auto& bounds = level.emplace_back();
		size_t pos = page.offset;
		for (auto& member : page.members) {
			if (budget.interrupted())
				return {Status::interrupted};
			if (receipts[pos].has_evidence() || plan.required[pos] != member.rank() ||
			    !valid(member.evidence()) || !member.has_earliest_ns() || !member.has_latest_ns() ||
			    member.latest_ns() < member.earliest_ns())
				return {Status::invalid_plan};
			const auto bytes = member.ByteSizeLong();
			if (bytes > bytes_left)
				return {Status::incomplete};
			bytes_left -= bytes;
			bounds.lower.emplace_back(member.earliest_ns(), member.rank());
			bounds.upper.emplace_back(member.latest_ns(), member.rank());
			exact &= member.earliest_ns() == member.latest_ns();
			// Keep EventKey views in fixed, owned storage across page destruction.
			auto& stored = receipts[pos++];
			stored = std::move(member);
			if (!seen.insert(key(stored.evidence())).second)
				return {Status::mismatch};
			++received;
		}
		trim(bounds.lower, keep, all);
		trim(bounds.upper, keep, all);
	}
	if (received != n)
		return {Status::incomplete};
	while (level.size() > 1) {
		std::vector<Bounds> next;
		for (size_t i = 0; i < level.size(); i += 2) {
			if (budget.interrupted())
				return {Status::interrupted};
			if (i + 1 == level.size()) {
				next.push_back(std::move(level[i]));
				break;
			}
			const auto& left = level[i];
			const auto& right = level[i + 1];
			next.push_back({merge_times(left.lower, right.lower, keep, all),
			                merge_times(left.upper, right.upper, keep, all)});
		}
		level = std::move(next);
	}
	const auto& root = level.front();
	const auto pos = all ? 0 : keep - 1;
	Readiness result;
	result.threshold = TimeRange{root.lower[pos].first, root.upper[pos].first};
	if (all && n > 1)
		result.second_latest = TimeRange{root.lower[1].first, root.upper[1].first};
	std::string proof = std::format("{}/{}/{}/{}/", plan.cut_digest, plan.generation,
	                                static_cast<int>(plan.predicate), plan.quorum);
	size_t output = 96;
	for (auto& member : receipts) {
		if (budget.interrupted())
			return {Status::interrupted};
		proof += sha256_hex(member.SerializeAsString());
		if (member.latest_ns() < result.threshold->earliest || member.earliest_ns() > result.threshold->latest)
			continue;
		output += member.ByteSizeLong() + 8;
		if (output > budget.max_result_bytes)
			return {Status::incomplete};
		result.candidates.push_back(std::move(member));
	}
	if (exact && result.second_latest && result.candidates.size() == 1)
		result.single_rank_limit_ns = distance(result.second_latest->earliest, result.threshold->earliest);
	result.digest = sha256_hex(proof);
	result.status = Status::ok;
	return result;
}

Status check_collective(const v1::AggregateNode& node, const SolveBudget& budget) {
	if (node.predicate() != v1::ALL)
		return Status::unsupported_gate;
	if (!node.complete() || node.missing_ranks_size() || !node.has_maximum_ready_ns() || !node.has_upper_ready_ns())
		return Status::incomplete;
	const auto n = static_cast<size_t>(node.members_size());
	if (n > budget.max_events || n > budget.max_edges)
		return Status::incomplete;
	if (auto status = check_partitions(node, budget); status != Status::ok)
		return status;
	ReadinessPlan plan{node.aggregate_id(), 1, node.predicate()};
	v1::CollectiveActivity required;
	std::string bitmap((n + 7) / 8, '\0');
	for (const auto& member : node.members()) {
		const auto pos = plan.required.size();
		bitmap[pos / 8] |= static_cast<char>(1U << (pos % 8));
		plan.required.push_back(member.rank());
		required.add_members(member.rank());
	}
	if (bitmap != node.ready_bitmap() || sha256_hex(required.SerializeAsString()) != node.required_member_digest())
		return Status::mismatch;
	auto read = [&](size_t i) {
		const auto begin = i * page_limit, end = std::min(n, begin + page_limit);
		ReadinessPage page{plan.cut_digest, plan.generation, static_cast<uint32_t>(begin)};
		page.members.assign(node.members().begin() + begin, node.members().begin() + end);
		return page;
	};
	const auto reduced = reduce_readiness(plan, (n + page_limit - 1) / page_limit, read, budget);
	if (reduced.status != Status::ok)
		return reduced.status;
	if (reduced.threshold->earliest != node.maximum_ready_ns() ||
	    reduced.threshold->latest != node.upper_ready_ns() ||
	    reduced.second_latest.has_value() != node.has_second_ready_ns() ||
	    reduced.second_latest.has_value() != node.has_second_upper_ns() ||
	    (reduced.second_latest && (reduced.second_latest->earliest != node.second_ready_ns() ||
	                               reduced.second_latest->latest != node.second_upper_ns())) ||
	    !std::ranges::equal(reduced.candidates, node.latest_ranks(), {}, &Member::rank))
		return Status::mismatch;
	return Status::ok;
}

InventoryPages partition_inventory(std::span<const DeviceSource> sources, const SolveBudget& budget) {
	if (sources.size() > max_shards * kDeviceSourceLimit || sources.size() > budget.max_events)
		return {Status::incomplete};
	using Device = std::tuple<std::string_view, std::string_view, std::string_view>;
	std::map<Device, std::vector<size_t>> groups;
	std::map<Device, Device> alias;
	std::map<Device, uint64_t> physical_generation;
	std::map<std::pair<Device, uint32_t>, std::map<uint64_t, uint64_t>> owners;
	size_t remaining = budget.max_input_bytes;
	std::set<std::pair<std::string_view, std::string_view>> identities;
	for (size_t i = 0; i < sources.size(); ++i) {
		if (budget.interrupted())
			return {Status::interrupted};
		const auto& d = sources[i];
		if (!device_source_error(sources.subspan(i, 1)).empty())
			return {Status::invalid_plan};
		const size_t bytes = sizeof(DeviceSource) + d.contexts.size() * sizeof(uint32_t) + d.job.size() +
		                     d.host.size() + d.device.size() + d.source.size() + d.attestor.size() +
		                     d.physical_device.size() + d.sharing.size();
		if (bytes > remaining)
			return {Status::incomplete};
		remaining -= bytes;
		if (!identities.emplace(d.job, d.source).second || !identities.emplace(d.job, d.attestor).second)
			return {Status::mismatch};
		Device physical{d.job, d.host, d.physical_device.empty() ? d.device : d.physical_device};
		const auto generation = d.physical_device.empty() ? d.generation : d.physical_generation;
		if (physical_generation.emplace(physical, generation).first->second != generation)
			return {Status::mismatch};
		for (auto context : d.contexts) {
			auto& intervals = owners[{physical, context}];
			const auto begin = d.owner_begin_ns;
			const auto end = d.owner_end_ns ? d.owner_end_ns : UINT64_MAX;
			auto next = intervals.lower_bound(begin);
			if ((next != intervals.end() && next->first < end) ||
			    (next != intervals.begin() && std::prev(next)->second > begin))
				return {Status::mismatch};
			intervals.emplace_hint(next, begin, end);
		}
		auto [it, added] = alias.emplace(Device{d.job, d.host, d.device}, physical);
		if (!added && it->second != physical)
			return {Status::mismatch};
		auto& group = groups[physical];
		if (group.size() == kDeviceSourceLimit)
			return {Status::incomplete};
		group.push_back(i);
	}
	InventoryPages result;
	for (const auto& [_, indices] : groups) {
		if (budget.interrupted())
			return {Status::interrupted};
		if (result.pages.empty() || result.pages.back().size() + indices.size() > kDeviceSourceLimit) {
			if (result.pages.size() == max_shards)
				return {Status::incomplete};
			result.pages.emplace_back();
		}
		auto& page = result.pages.back();
		page.insert(page.end(), indices.begin(), indices.end());
	}
	for (const auto& page : result.pages) {
		std::vector<DeviceSource> local;
		for (auto i : page)
			local.push_back(sources[i]);
		if (!device_source_error(local).empty())
			return {Status::invalid_plan};
	}
	result.status = Status::ok;
	return result;
}
}  // namespace etrace::causality::partition
