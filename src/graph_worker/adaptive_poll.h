#pragma once

#include <cstddef>
#include <cstdint>

#include "platform/time.h"

namespace etrace::causality {

struct AdaptivePollConfig {
	bool enabled = false;
	Duration active_interval = 150ms;
	Duration idle_cap = 2000ms;
	uint32_t max_immediate_polls = 3;
	uint32_t jitter_ppm = 100000;
	uint64_t seed = 0x517cc1b727220a95ULL;
};

struct PollOutcome {
	size_t found = 0;
	size_t confirmed = 0;
	size_t batch_limit = 8;
	bool backend_pressure = false;
};

class AdaptivePoller {
public:
	explicit AdaptivePoller(AdaptivePollConfig cfg = {});

	Duration next_delay(const PollOutcome& outcome);
	uint32_t empty_streak() const noexcept { return empty_polls_; }
	uint32_t immediate_streak() const noexcept { return immediate_count_; }

private:
	Duration apply_jitter(Duration base);

	AdaptivePollConfig cfg_;
	uint32_t empty_polls_ = 0;
	uint32_t immediate_count_ = 0;
	uint32_t pressure_streak_ = 0;
	uint64_t rng_state_ = 0;
};

}  // namespace etrace::causality
