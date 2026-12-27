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

struct DeviceCoverage {
	const DeviceSource* registration = nullptr;
	const v1::Event* open = nullptr;
	const v1::Event* close = nullptr;
	TimeSlices work;
	TimeSlices opaque;
	std::string_view issue;
	bool conflict = false;
};

std::map<ResourceKey, DeviceCoverage> verify_device_coverage(const v1::WindowInput& input,
                                                             const std::map<EventKey, const v1::Event*>& events,
                                                             const SolveBudget& budget);

}  // namespace etrace::causality
