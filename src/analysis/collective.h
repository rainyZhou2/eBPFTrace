#pragma once

#include <map>
#include <set>
#include <string_view>
#include <tuple>
#include <vector>

#include "causality/v1/diagnosis.pb.h"

namespace etrace::causality {

class Collectives {
public:
	using Key = std::tuple<std::string_view, uint64_t, std::string_view, uint64_t>;
	static Key key(const v1::CollectiveActivity& activity);
	void add(const v1::Event& event);
	std::vector<const v1::Event*> predecessors(const v1::Event& event, bool include_peers, bool& truncated) const;
	bool binds(const v1::Event& before, const v1::Event& after, const v1::Identity& resource) const;
	bool barrier_binds(const v1::Event& before, const v1::Event& after) const;
	std::vector<const v1::Event*> barrier_evidence(const v1::Event& after) const;
	void report(v1::Diagnosis& diagnosis, const std::set<const v1::Event*>& reached,
	            const std::map<std::pair<std::string_view, uint64_t>, const v1::Event*>& events) const;

private:
	using Phases = std::map<std::pair<uint32_t, v1::Phase>, const v1::Event*>;
	struct Group {
		const v1::CollectiveActivity* descriptor = nullptr;
		std::set<uint32_t> members;
		Phases phases;
		std::map<uint32_t, const v1::Event*> arrivals;
		std::vector<const v1::Event*> invalid;
		bool conflict = false;
		bool incomplete = false;
	};

	std::map<Key, Group> groups_;
};

}  // namespace etrace::causality
