#pragma once

#include <map>
#include <set>
#include <span>
#include <string>
#include <tuple>
#include <vector>

#include "causality/rules.h"

namespace etrace::causality {

class DependencyIndex {
public:
	explicit DependencyIndex(const Window& window);

	std::vector<v1::Dependency> discover(const v1::Event& dependent, std::set<std::string>& reasons) const;

	void append_peer_context(v1::Diagnosis& report, std::set<EventKey>& evidence, size_t max_edges) const;

private:
	using Producer = std::tuple<v1::Relation, std::string_view, ResourceKey, std::string_view, uint64_t>;
	struct Match {
		const v1::Event* first = nullptr;
		const v1::Event* second = nullptr;
		void add(const v1::Event& event);
		void keep_latest_end(const v1::Event& event);
	};
	using Timeline = std::map<int64_t, Match>;
	using Actor = std::pair<std::string_view, ResourceKey>;
	using Timelines = std::map<Actor, Timeline>;
	struct Gate {
		const v1::Event* event;
		const v1::Identity* record;
	};

	static const Match* preceding(const Timelines& timelines, const v1::Event& event, const v1::Identity& id,
	                              int64_t at);
	int64_t thread_time(const v1::Event& event, const v1::ClockStamp& stamp) const;
	Match quota_overlap(const v1::Event& event, const v1::Identity& id) const;
	std::span<const Gate> stream_gates(const v1::Event& event, const v1::Identity& id,
	                                   std::set<std::string>& reasons) const;

	const Window& window_;
	std::map<Producer, Match> producers_;
	std::map<Producer, std::vector<Gate>> gates_;
	std::map<std::pair<Collectives::Key, ResourceKey>, Match> transfers_;
	std::map<Actor, uint64_t> monotonic_epochs_;
	Timelines thread_order_;
	Timelines stream_order_;
	Timelines quota_samples_;
	using ObservationKey = std::tuple<LinuxObservation, Actor, uint64_t>;
	struct Observation {
		const v1::Event* event;
		uint64_t latest_end;
	};
	std::map<ObservationKey, std::vector<Observation>> observations_;
};

}  // namespace etrace::causality
