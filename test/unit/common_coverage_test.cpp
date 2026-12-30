#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <random>
#include "core/causality/common_coverage.h"

namespace etrace::causality {
namespace {
using Intervals = std::vector<CoverageInterval>;

TEST(CommonCoverage, IntersectsConservativeEndpointsAndExcludesEveryGap) {
	std::array windows{CoverageWindow{{1, 200}, 3, {{3, 4}, {51, 76}, {24, 41}}},
	                   CoverageWindow{{10, 180}, 5, {{80, 81}, {150, 179}, {44, 50}}}};
	const Intervals expected{{15, 21}, {86, 145}};
	EXPECT_EQ(common_coverage(windows), expected);
	std::ranges::reverse(windows);
	EXPECT_EQ(common_coverage(windows), expected);
	windows[0].missing.push_back({10, 180});
	EXPECT_TRUE(common_coverage(windows).empty());
}

TEST(CommonCoverage, UnknownOverflowAndTouchingBoundariesStayOpen) {
	EXPECT_TRUE(common_coverage({}).empty());
	for (auto w : {CoverageWindow{{INT64_MIN, INT64_MIN + 2}, 3, {}}, CoverageWindow{{1, 10}, UINT64_MAX, {}},
	               CoverageWindow{{INT64_MAX - 1, INT64_MAX}, 2, {}}, CoverageWindow{{1, 10}, 1, {{0, 2}}},
	               CoverageWindow{{1, 10}, 1, {{2, 2}}}}) {
		EXPECT_TRUE(common_coverage(std::span{&w, 1}).empty());
	}
	std::array windows{CoverageWindow{{0, 10}, 1, {}}, CoverageWindow{{8, 20}, 1, {}}};
	EXPECT_TRUE(common_coverage(windows).empty());
}

TEST(CommonCoverage, MatchesIndependentPointScan) {
	std::mt19937 rng(372);
	for (int iteration = 0; iteration < 200; ++iteration) {
		std::vector<CoverageWindow> windows;
		for (int i = 0; i < 4; ++i) {
			auto& source = windows.emplace_back(CoverageWindow{{-10, 110}, rng() % 6, {}});
			for (int hole = 0; hole < 3; ++hole) {
				const auto start = static_cast<int>(rng() % 100);
				source.missing.push_back({start, start + 1 + static_cast<int>(rng() % 5)});
			}
		}
		const auto common = common_coverage(windows);
		for (int point = -12; point <= 112; ++point) {
			bool covered = true;
			for (const auto& source : windows) {
				auto error = static_cast<int64_t>(source.uncertainty_ns);
				covered &=
				        point - error >= source.range.begin_ns && point + error < source.range.end_ns;
				for (auto gap : source.missing)
					covered &= point + error < gap.begin_ns || point - error >= gap.end_ns;
			}
			EXPECT_EQ(covered, std::ranges::any_of(common, [&](auto span) {
				          return point >= span.begin_ns && point < span.end_ns;
			          }));
		}
	}
}
}  // namespace
}  // namespace etrace::causality
