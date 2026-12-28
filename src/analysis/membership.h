#pragma once

#include <map>
#include <set>
#include <string_view>
#include <tuple>

#include "causality/v1/events.pb.h"

namespace etrace::causality {

class MembershipIndex {
public:
	struct Snapshot {
		const v1::GroupMembership* header = nullptr;
		std::map<uint32_t, const v1::Event*> chunks;
		std::map<uint32_t, const v1::RankBinding*> bindings;
		std::set<uint32_t> members;
		std::string_view issue;
		std::string mapping_digest;

		bool contains(const v1::Event& event) const;
	};

	void add(const v1::Event& event);
	void verify();
	const Snapshot* find(const v1::CollectiveActivity& activity) const;

private:
	using Key = std::tuple<std::string_view, uint64_t, v1::RankSpace>;
	std::map<Key, Snapshot> snapshots_;
};

}  // namespace etrace::causality
