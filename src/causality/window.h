#pragma once

#include <absl/container/flat_hash_map.h>
#include <absl/container/flat_hash_set.h>

#include <map>
#include <set>
#include <vector>

#include "analysis/collective.h"
#include "analysis/topology.h"
#include "causality/engine.h"
#include "core/causality/contracts.h"
#include "core/causality/facts.h"

namespace etrace::causality {

void mark_boundary(v1::Diagnosis& out, const v1::EventId& event, std::string_view reason);

struct Window : public ResourceView {
	Window(const v1::WindowInput& input, const SolveBudget& budget, v1::Diagnosis& diagnosis);

	const v1::Event* find_event(const EventKey& id) const override;
	std::span<const v1::Event* const> events_for_resource(const ResourceKey& resource) const override;
	bool lifecycle_allows(const v1::Event& event, const v1::Identity& resource) const override;
	bool collective_binds(const v1::Event& before, const v1::Event& after,
	                      const v1::Identity& resource) const override;

	std::map<EventKey, const v1::Event*> events;
	absl::flat_hash_set<std::string_view> gaps;
	std::map<std::string_view, std::vector<const v1::Event*>> localized_gaps;
	TopologyIndex topology;
	MembershipIndex memberships;
	Collectives collectives;
	size_t indexed_units = 0;
	std::string_view probe_rotation_seed;
	bool incomplete_index = false;
	bool externally_sliced = false;
	bool incomplete_candidates = false;

	int64_t end_ns() const noexcept { return end_ns_; }
	bool contains_interval(const v1::Event& event) const;
	std::string redundancy(const v1::TopologyBinding& b) const {
		return topology.redundancy(b, begin_ns_, end_ns_);
	}
	bool unique_bio_pair(const ResourceKey& resource) const;
	size_t candidate_limit() const noexcept { return budget_.max_edges; }
	[[nodiscard]] bool interrupted() const noexcept { return budget_.interrupted(); }

private:
	SolveBudget budget_;
	int64_t begin_ns_;
	int64_t end_ns_;
	absl::flat_hash_set<ResourceKey> omitted_bios_;
	bool lifecycle_incomplete_ = false;
	void record_lifecycle(const v1::Event& event);
	struct Lifetime {
		const v1::Event* create = nullptr;
		const v1::Event* destroy = nullptr;
		bool conflict = false;
	};
	absl::flat_hash_map<ResourceKey, Lifetime> lifetimes_;
	absl::flat_hash_map<ResourceKey, std::vector<const v1::Event*>> resource_index_;
};

}  // namespace etrace::causality
