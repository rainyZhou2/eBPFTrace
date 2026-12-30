#include "core/causality/common_coverage.h"

#include <algorithm>
#include <limits>

namespace etrace::causality {
std::vector<CoverageInterval> common_coverage(std::span<const CoverageWindow> streams) {
	if (streams.empty())
		return {};
	constexpr auto high = std::numeric_limits<int64_t>::max();
	constexpr auto low = std::numeric_limits<int64_t>::min();
	int64_t begin = low, end = high;
	std::vector<CoverageInterval> missing;
	for (const auto& source : streams) {
		const auto [left, right] = source.range;
		if (source.uncertainty_ns > static_cast<uint64_t>(high))
			return {};
		const auto error = static_cast<int64_t>(source.uncertainty_ns);
		if (left > high - error || right < low + error)
			return {};
		begin = std::max(begin, left + error);
		end = std::min(end, right - error);
		if (begin >= end)
			return {};
		for (auto [a, b] : source.missing) {
			if (a >= b || a < left || b > right)
				return {};
			missing.push_back({a < low + error ? low : a - error, b > high - error ? high : b + error});
		}
	}
	std::ranges::sort(missing, {}, &CoverageInterval::begin_ns);
	std::vector<CoverageInterval> result;
	for (const auto& gap : missing) {
		if (gap.begin_ns >= end)
			break;
		if (begin < gap.begin_ns)
			result.push_back({begin, gap.begin_ns});
		begin = std::max(begin, gap.end_ns);
		if (begin >= end)
			break;
	}
	if (begin < end)
		result.push_back({begin, end});
	return result;
}
}  // namespace etrace::causality
