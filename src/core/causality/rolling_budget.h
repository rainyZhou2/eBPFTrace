#pragma once

#include <cstdint>
#include <deque>
#include <map>
#include <string>
#include <utility>

namespace etrace::causality {

struct RollingBudgetConfig {
	uint32_t base_ppm = 6000;
	uint32_t enhanced_ppm = 50000;
	uint32_t reserve_ppm = 1000;
	uint32_t max_duration_s = 30;
};

bool fits_rolling_windows(uint64_t spent_short_ppm_s, uint64_t spent_hour_ppm_s, const RollingBudgetConfig& cfg,
                          uint32_t duration_s);

class RollingPpmBudget {
public:
	static constexpr int64_t kShortWindowSeconds = 300;
	static constexpr int64_t kLongWindowSeconds = 3600;

	explicit RollingPpmBudget(RollingBudgetConfig cfg = {});

	bool reserve(const std::string& plan_key, uint64_t generation, int64_t now_s, uint32_t duration_s);
	void recover_unresolved(const std::string& plan_key, uint64_t generation, int64_t start_s,
	                        uint32_t full_duration_s);

	uint64_t spent_in_window(int64_t now_s, int64_t window_s) const;

private:
	struct Reservation {
		int64_t start_s = 0;
		int64_t end_s = 0;
	};

	void prune(int64_t now_s);
	uint64_t delta_ppm() const noexcept;

	RollingBudgetConfig cfg_;
	std::deque<Reservation> history_;
	std::map<std::pair<std::string, uint64_t>, Reservation> seen_keys_;
};

}  // namespace etrace::causality
