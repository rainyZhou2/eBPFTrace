#pragma once

#include <cstdint>
#include <span>
#include <vector>

namespace etrace::causality {
struct CoverageInterval {
	int64_t begin_ns, end_ns;
	bool operator==(const CoverageInterval&) const = default;
};

struct CoverageWindow {
	CoverageInterval range;
	uint64_t uncertainty_ns;
	std::vector<CoverageInterval> missing;
};

// Half-open normalized event times. The bound also applies to each hole.
std::vector<CoverageInterval> common_coverage(std::span<const CoverageWindow> streams);
}  // namespace etrace::causality
