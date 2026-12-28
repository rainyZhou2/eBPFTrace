#pragma once

#include <map>
#include <optional>
#include <set>
#include <string_view>
#include <tuple>
#include <vector>

#include "analysis/membership.h"
#include "causality/v1/diagnosis.pb.h"
#include "core/causality/facts.h"

namespace etrace::causality {

class Collectives {
public:
	using Key = std::tuple<std::string_view, uint64_t, std::string_view, uint64_t, uint32_t,
	                       std::optional<uint32_t>, std::optional<uint32_t>, std::string_view>;
	enum class Operation { all, from_root, to_root, exchange, pair, any, quorum, unknown };
	using Phases = std::multimap<std::pair<uint32_t, v1::Phase>, const v1::Event*>;
	using Transfer = std::tuple<uint32_t, std::optional<uint32_t>, v1::CollectiveActivity::Role,
	                            std::optional<uint32_t>, std::optional<uint32_t>, uint32_t, std::string_view>;
	struct Group {
		const v1::Event* descriptor = nullptr;
		const MembershipIndex::Snapshot* snapshot = nullptr;
		Operation operation = Operation::unknown;
		std::set<uint32_t> inline_members;
		Phases phases;
		std::set<Transfer> transfers;
		std::map<uint32_t, const v1::Event*> arrivals;
		std::map<uint32_t, std::map<uint32_t, uint64_t>> exchange;
		std::vector<const v1::Event*> invalid;
		std::set<std::string_view> issues;
		bool conflict = false;
		bool incomplete = false;

		const std::set<uint32_t>& members() const;
		const v1::Event* ready(uint32_t rank) const;
	};

	static Key key(const v1::CollectiveActivity& activity);
	void add(const v1::Event& event, const MembershipIndex& memberships);
	const Group* find(const v1::CollectiveActivity& activity) const;
	std::vector<const v1::Event*> predecessors(const v1::Event& event, bool include_peers, bool& truncated,
	                                           size_t limit) const;
	bool bridge(const v1::Event& before, const v1::Event& after, const v1::Identity& resource,
	            const std::vector<std::string>& trusted_memberships) const;
	bool binds(const v1::Event& before, const v1::Event& after, const v1::Identity& resource) const;
	void report(v1::Diagnosis& diagnosis, const std::set<const v1::Event*>& reached,
	            const std::map<EventKey, const v1::Event*>& events, size_t scan_budget) const;

private:
	std::map<Key, Group> groups_;
};

}  // namespace etrace::causality
