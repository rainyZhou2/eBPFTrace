#pragma once

#include <cstdint>
#include <deque>
#include <map>
#include <optional>
#include <string>
#include <vector>

#include "causality/v1/events.pb.h"
#include "core/causality/facts.h"

namespace etrace::causality {

struct ClockSample {
	uint64_t provider_ns = 0;
	uint64_t host_ns = 0;
};

struct ClockCalibration {
	double slope = 1.0;
	int64_t offset_ns = 0;
	uint64_t uncertainty_ns = 0;
	uint64_t epoch = 1;
	bool calibrated = false;
};

// Fits t_host = slope * t_provider + offset_ns from paired clock samples
// and bumps calibration_epoch on clock jumps or refits (SPEC §5.3).
class ClockCalibrator {
public:
	explicit ClockCalibrator(uint64_t max_residual_ns = 500000);

	void add_sample(const std::string& domain, ClockSample sample);
	void bump_epoch(const std::string& domain);
	ClockCalibration calibration(const std::string& domain) const;
	void apply(const std::string& domain, uint64_t raw_ns, v1::ClockStamp& out) const;

private:
	struct DomainState {
		std::deque<ClockSample> samples;
		ClockCalibration fit;
	};

	static ClockCalibration fit_samples(const std::deque<ClockSample>& samples, uint64_t epoch,
	                                    uint64_t max_residual_ns);

	uint64_t max_residual_ns_;
	std::map<std::string, DomainState> domains_;
};

// Bounded per-job reorder window with watermark tracking. Events arriving
// behind the watermark are still emitted but flagged as late revisions.
class ReorderWindow {
public:
	struct Output {
		v1::Event event;
		bool late_revision = false;
	};

	explicit ReorderWindow(uint64_t window_ns = 50000000, size_t max_buffered = 16384);

	// Returns true if accepted; false if dropped due to capacity (caller should emit CoverageGap).
	bool push(v1::Event event);
	std::vector<Output> drain_ready(int64_t now_ns);
	std::vector<Output> flush_all();
	int64_t watermark_ns() const noexcept { return watermark_ns_; }
	size_t buffered() const noexcept { return buffer_.size(); }

private:
	uint64_t window_ns_;
	size_t max_buffered_;
	int64_t watermark_ns_ = 0;
	std::multimap<int64_t, v1::Event> buffer_;
};

}  // namespace etrace::causality
