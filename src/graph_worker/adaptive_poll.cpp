#include "graph_worker/adaptive_poll.h"

#include <algorithm>

namespace etrace::causality {

AdaptivePoller::AdaptivePoller(AdaptivePollConfig cfg) : cfg_(cfg), rng_state_(cfg.seed ? cfg.seed : 1ULL) {
	if (cfg_.active_interval <= Duration(0))
		cfg_.active_interval = 100ms;
	if (cfg_.idle_cap < cfg_.active_interval)
		cfg_.idle_cap = cfg_.active_interval;
	if (cfg_.jitter_ppm > 500000)
		cfg_.jitter_ppm = 500000;
}

Duration AdaptivePoller::apply_jitter(Duration base) {
	if (cfg_.jitter_ppm == 0 || base <= Duration(0))
		return base;
	rng_state_ ^= rng_state_ << 13;
	rng_state_ ^= rng_state_ >> 7;
	rng_state_ ^= rng_state_ << 17;
	const int64_t span_ppm = static_cast<int64_t>(cfg_.jitter_ppm) * 2;
	const int64_t offset_ppm =
	        static_cast<int64_t>(rng_state_ % static_cast<uint64_t>(span_ppm + 1)) - cfg_.jitter_ppm;
	const auto ns = base.count();
	const int64_t adjusted = ns + (ns / 1000000) * offset_ppm;
	return std::clamp(Duration(std::max<int64_t>(1, adjusted)), Duration(1), cfg_.idle_cap);
}

Duration AdaptivePoller::next_delay(const PollOutcome& outcome) {
	if (!cfg_.enabled)
		return cfg_.idle_cap;

	if (outcome.backend_pressure) {
		immediate_count_ = 0;
		pressure_streak_ = std::min<uint32_t>(6, pressure_streak_ + 1);
		const int64_t factor = int64_t{1} << pressure_streak_;
		const auto scaled = cfg_.active_interval.count() > cfg_.idle_cap.count() / factor
		                            ? cfg_.idle_cap
		                            : Duration(cfg_.active_interval.count() * factor);
		return apply_jitter(scaled);
	}

	pressure_streak_ = 0;
	const size_t half = std::max<size_t>(1, outcome.batch_limit / 2);
	if (outcome.confirmed >= half && immediate_count_ < cfg_.max_immediate_polls) {
		++immediate_count_;
		empty_polls_ = 0;
		return Duration(0);
	}

	immediate_count_ = 0;
	if (outcome.found > 0) {
		empty_polls_ = 0;
		return apply_jitter(cfg_.active_interval);
	}

	empty_polls_ = std::min<uint32_t>(6, empty_polls_ + 1);
	const int64_t factor = int64_t{1} << empty_polls_;
	const auto backoff = cfg_.active_interval.count() > cfg_.idle_cap.count() / factor
	                             ? cfg_.idle_cap
	                             : Duration(cfg_.active_interval.count() * factor);
	return apply_jitter(backoff);
}

}  // namespace etrace::causality
