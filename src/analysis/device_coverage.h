#pragma once

#include <map>
#include <set>
#include <vector>

#include "causality/engine.h"
#include "core/causality/facts.h"

namespace etrace::causality {

using TimeSlice = std::pair<int64_t, int64_t>;
using TimeSlices = std::vector<TimeSlice>;

void merge_slices(TimeSlices& slices);

struct CoverageStream {
	const DeviceSource* registration = nullptr;
	const v1::Event* open = nullptr;
	const v1::Event* close = nullptr;
	std::vector<const v1::Event*> pulses;
};
struct DeviceCoverage {
	std::map<std::string_view, CoverageStream> streams;
	std::vector<const v1::Event*> proof;
	std::set<ResourceKey> contexts;
	TimeSlices work, inner_work, compute, inner_compute;
	TimeSlices opaque;
	std::string_view issue;
	bool conflict = false;
};

std::map<ResourceKey, DeviceCoverage> verify_device_coverage(const v1::WindowInput& input,
                                                             const std::map<EventKey, const v1::Event*>& events,
                                                             const SolveBudget& budget);

}  // namespace etrace::causality
