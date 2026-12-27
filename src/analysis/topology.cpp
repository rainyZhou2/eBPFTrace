#include "analysis/topology.h"

#include <algorithm>

namespace etrace::causality {
void TopologyIndex::add(const v1::Event& event, bool gap) {
	const auto& b = event.topology_binding();
	auto& history = history_[{b.cluster(), key(b.resource_a())}];
	constexpr size_t kMaxVersions = 256;
	if (gap || history.bindings.size() >= kMaxVersions)
		history.incomplete = true;
	else
		history.bindings.push_back(&b);
}

TopologyStatus TopologyIndex::check(const v1::Event& event) const {
	const auto& io = event.storage_io();
	if (io.phase() != v1::StorageIO::DEVICE_SERVICE && io.phase() != v1::StorageIO::REPLICA_ACK)
		return TopologyStatus::verified;
	const auto found = history_.find({io.cluster(), key(io.target())});
	if (found == history_.end())
		return io.require_topology() ? TopologyStatus::incomplete : TopologyStatus::verified;
	const auto begin = time_range(start(event));
	const auto finish = time_range(dependency_time(event, true));
	if (!begin || !finish || found->second.incomplete)
		return TopologyStatus::incomplete;
	auto covers = [&](const v1::TopologyBinding* binding) {
		return binding->complete() && binding->mapping_quality() == "authoritative" &&
		       binding->snapshot_id() == io.snapshot_ref() && binding->valid_from_ns() <= begin->earliest &&
		       binding->valid_until_ns() > finish->latest;
	};
	bool matched = false;
	for (const auto* b : found->second.bindings) {
		if (b->valid_until_ns() <= begin->earliest || b->valid_from_ns() > finish->latest)
			continue;
		if (!b->complete() || b->mapping_quality() != "authoritative")
			continue;
		if (key(b->resource_b()) != key(io.device()))
			return TopologyStatus::ambiguous;
		matched |= covers(b);
	}
	if (!matched)
		return TopologyStatus::incomplete;
	for (const auto& resource : event.resources()) {
		if (resource.kind() != "storage_object" && resource.kind() != "storage_chain")
			continue;
		const auto route = history_.find({io.cluster(), key(resource)});
		if (route == history_.end() || route->second.incomplete ||
		    std::ranges::none_of(route->second.bindings, [&](const auto* b) {
			    return covers(b) && key(b->resource_b()) == key(io.target());
		    }))
			return TopologyStatus::incomplete;
	}
	return TopologyStatus::verified;
}
}  // namespace etrace::causality
