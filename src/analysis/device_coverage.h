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

struct Window;
struct CoverageStream {
	const DeviceSource* registration = nullptr;
	const v1::Event* open = nullptr;
	const v1::Event* close = nullptr;
	std::vector<const v1::Event*> pulses;
	std::vector<const v1::Event*> markers;
	std::map<std::pair<EventKey, EventKey>, TimeSlice> sealed;
	bool segmented = false;
	bool verified = false;
};
struct DeviceCoverage {
	std::map<std::string_view, CoverageStream> streams;
	std::vector<const v1::Event*> proof;
	std::set<ResourceKey> contexts;
	TimeSlices work, inner_work, compute, inner_compute, copy, inner_copy;
	TimeSlices unknown, expired;
	std::set<std::string_view> classes{"compute", "copy", "communication"};
	std::string_view partial_issue;
	TimeSlices opaque, concurrent_nccl;
	std::set<EventKey> nccl_kernels;
	std::string_view issue;
	bool conflict = false;
};

std::map<ResourceKey, DeviceCoverage> verify_device_coverage(const v1::WindowInput& input, const Window& window,
                                                             const SolveBudget& budget);

}  // namespace etrace::causality
