#include "core/causality/rolling_budget.h"

#include <algorithm>
#include <limits>

namespace etrace::causality {

bool fits_rolling_windows(uint64_t spent_short_ppm_s, uint64_t spent_hour_ppm_s, const RollingBudgetConfig& cfg,
                          uint32_t duration_s) {
	if (duration_s == 0 || duration_s > cfg.max_duration_s || duration_s > 30)
		return false;
	if (cfg.enhanced_ppm > 50000 || static_cast<uint64_t>(cfg.base_ppm) + cfg.reserve_ppm > 10000)
		return false;
	const uint64_t extra_rate = cfg.enhanced_ppm > cfg.base_ppm ? (cfg.enhanced_ppm - cfg.base_ppm) : 0;
	const uint64_t add = static_cast<uint64_t>(duration_s) * extra_rate;
	const uint64_t headroom_ppm = 10000ULL - cfg.base_ppm - cfg.reserve_ppm;
	const uint64_t short_cap = static_cast<uint64_t>(RollingPpmBudget::kShortWindowSeconds) * headroom_ppm;
	const uint64_t hour_cap = static_cast<uint64_t>(RollingPpmBudget::kLongWindowSeconds) * headroom_ppm;
	if (add > std::numeric_limits<uint64_t>::max() - spent_short_ppm_s ||
	    add > std::numeric_limits<uint64_t>::max() - spent_hour_ppm_s)
		return false;
	return (spent_short_ppm_s + add <= short_cap) && (spent_hour_ppm_s + add <= hour_cap);
}

RollingPpmBudget::RollingPpmBudget(RollingBudgetConfig cfg) : cfg_(cfg) {}

uint64_t RollingPpmBudget::delta_ppm() const noexcept {
	return cfg_.enhanced_ppm > cfg_.base_ppm ? (cfg_.enhanced_ppm - cfg_.base_ppm) : 0;
}

void RollingPpmBudget::prune(int64_t now_s) {
	const int64_t cutoff = now_s - kLongWindowSeconds;
	while (!history_.empty() && history_.front().end_s <= cutoff)
		history_.pop_front();
	for (auto it = seen_keys_.begin(); it != seen_keys_.end();) {
		if (it->second.end_s <= cutoff)
			it = seen_keys_.erase(it);
		else
			++it;
	}
}

uint64_t RollingPpmBudget::spent_in_window(int64_t now_s, int64_t window_s) const {
	if (window_s <= 0)
		return 0;
	const int64_t win_start = now_s - window_s;
	const uint64_t rate = delta_ppm();
	uint64_t total_ppm_s = 0;
	for (const auto& r : history_) {
		const int64_t past_overlap =
		        std::max<int64_t>(0, std::min(r.end_s, now_s) - std::max(r.start_s, win_start));
		const int64_t future_reserved = std::max<int64_t>(0, r.end_s - std::max(r.start_s, now_s));
		const uint64_t seconds = static_cast<uint64_t>(past_overlap + future_reserved);
		total_ppm_s += seconds * rate;
	}
	return total_ppm_s;
}

bool RollingPpmBudget::reserve(const std::string& plan_key, uint64_t generation, int64_t now_s, uint32_t duration_s) {
	if (plan_key.empty())
		return false;
	prune(now_s);
	const std::pair<std::string, uint64_t> key{plan_key, generation};
	if (seen_keys_.contains(key))
		return true;
	const uint64_t spent_short = spent_in_window(now_s, kShortWindowSeconds);
	const uint64_t spent_hour = spent_in_window(now_s, kLongWindowSeconds);
	if (!fits_rolling_windows(spent_short, spent_hour, cfg_, duration_s))
		return false;
	const Reservation r{.start_s = now_s, .end_s = now_s + static_cast<int64_t>(duration_s)};
	history_.push_back(r);
	seen_keys_.emplace(key, r);
	return true;
}

void RollingPpmBudget::recover_unresolved(const std::string& plan_key, uint64_t generation, int64_t start_s,
                                          uint32_t full_duration_s) {
	if (plan_key.empty() || full_duration_s == 0)
		return;
	const std::pair<std::string, uint64_t> key{plan_key, generation};
	if (seen_keys_.contains(key))
		return;
	const uint32_t bounded = std::min<uint32_t>(full_duration_s, std::max<uint32_t>(30, cfg_.max_duration_s));
	const Reservation r{.start_s = start_s, .end_s = start_s + static_cast<int64_t>(bounded)};
	history_.push_back(r);
	seen_keys_.emplace(key, r);
}

}  // namespace etrace::causality
