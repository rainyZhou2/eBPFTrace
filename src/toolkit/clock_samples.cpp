#include "toolkit/clock_samples.h"

#include <algorithm>
#include <cstdlib>
#include "recorder/validate.h"
#include "toolkit/replay_service.h"

namespace etrace::toolkit {
namespace {
constexpr int64_t freshness_ns = 30000000000LL;
constexpr int64_t max_error_ns = 60000000000LL;
}  // namespace

void ClockSamples::add(std::string_view bytes, const recorder::pb::CaptureMetadata& meta) {
	recorder::pb::ClockEvidence sample;
	recorder::validation::parse(sample, bytes);
	if (sample.host_id() != meta.host_id() || sample.boot_id() != meta.boot_id())
		throw InvalidInput("clock outside source binding");
	if (!sample.synchronized() || !sample.epoch() || sample.monotonic_ns() <= 0 ||
	    (sample.source() != "kernel" && sample.source() != "chrony" && sample.source() != "ptp") ||
	    sample.error_ns() > max_error_ns || sample.offset_ns() < -max_error_ns ||
	    sample.offset_ns() > max_error_ns || sample.unix_ns() <= 0 ||
	    (sample.offset_ns() > 0 && sample.unix_ns() > INT64_MAX - sample.offset_ns())) {
		rejected_ = "clock_unsynchronized";
		return;
	}
	if (epoch_ && (epoch_ != sample.epoch() || source_ != sample.source())) {
		rejected_ = "clock_epoch_mismatch";
		return;
	}
	epoch_ = sample.epoch();
	source_ = sample.source();
	maximum_error_ = std::max(maximum_error_, sample.error_ns());
	Anchor anchor{sample.unix_ns() + sample.offset_ns(), sample.offset_ns(), sample.error_ns()};
	auto [it, added] = samples_.emplace(sample.monotonic_ns(), anchor);
	if (anchor.time_ns <= 0 || (!added && it->second != anchor))
		rejected_ = "clock_discontinuity";
}

void ClockSamples::seal() {
	if (!rejected_.empty())
		return;
	const Anchor* previous = nullptr;
	int64_t last_monotonic = 0;
	for (const auto& [mono, sample] : samples_) {
		if (previous &&
		    (sample.time_ns <= previous->time_ns ||
		     static_cast<uint64_t>(std::abs((sample.time_ns - previous->time_ns) - (mono - last_monotonic))) >
		             sample.error_ns + previous->error_ns ||
		     static_cast<uint64_t>(std::abs(sample.offset_ns - previous->offset_ns)) >
		             sample.error_ns + previous->error_ns)) {
			rejected_ = "clock_discontinuity";
			return;
		}
		previous = &sample;
		last_monotonic = mono;
		const auto host_time = sample.time_ns - sample.offset_ns;
		if (!receive_adjustments_.empty() && host_time <= receive_adjustments_.rbegin()->first) {
			rejected_ = "clock_discontinuity";
			return;
		}
		receive_adjustments_.emplace(host_time, sample.offset_ns + static_cast<int64_t>(sample.error_ns));
		const auto t = sample.time_ns;
		const auto through = t > INT64_MAX - freshness_ns ? INT64_MAX : t + freshness_ns;
		if (spans_.empty() || spans_.rbegin()->second < t)
			spans_.emplace(t, through);
		else
			spans_.rbegin()->second = through;
	}
}

std::optional<int64_t> ClockSamples::latest_receive_time(int64_t unix_ns) const {
	auto upper = receive_adjustments_.upper_bound(unix_ns);
	if (!rejected_.empty() || upper == receive_adjustments_.begin())
		return {};
	const auto [anchor, adjustment] = *std::prev(upper);
	if (unix_ns - anchor > freshness_ns || (adjustment > 0 && unix_ns > INT64_MAX - adjustment))
		return {};
	return unix_ns + adjustment;
}

bool ClockSamples::contains(int64_t begin, int64_t end) const {
	auto upper = spans_.upper_bound(begin);
	return upper != spans_.begin() && std::prev(upper)->second >= end;
}

bool ClockSamples::covers(uint64_t epoch, const causality::CoverageWindow& window) const {
	return rejected_.empty() && epoch == epoch_ && window.uncertainty_ns >= maximum_error_ &&
	       contains(window.range.begin_ns, window.range.end_ns);
}

bool ClockSamples::covers(const causality::v1::ClockStamp& stamp, std::set<std::string>& gaps) const {
	if (!rejected_.empty())
		gaps.insert(rejected_);
	else if (samples_.empty())
		gaps.insert("missing_clock_evidence");
	else if (!causality::time_range(stamp))
		gaps.insert("clock_uncertainty_unknown");
	else if (stamp.calibration_epoch() != epoch_)
		gaps.insert("clock_epoch_mismatch");
	else if (!contains(stamp.normalized_ns(), stamp.normalized_ns()))
		gaps.insert("clock_evidence_stale");
	else
		return true;
	return false;
}
}  // namespace etrace::toolkit
