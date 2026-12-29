#include "core/causality/clock.h"

#include <algorithm>
#include <cmath>
#include <limits>

namespace etrace::causality {

ClockCalibrator::ClockCalibrator(uint64_t max_residual_ns) : max_residual_ns_(max_residual_ns) {}

ClockCalibration ClockCalibrator::fit_samples(const std::deque<ClockSample>& samples, uint64_t epoch,
                                              uint64_t max_residual_ns) {
	ClockCalibration cal;
	cal.epoch = epoch;
	if (samples.empty() || std::ranges::any_of(samples, [](const ClockSample& s) {
		    return s.provider_ns > INT64_MAX || s.host_ns > INT64_MAX;
	    })) {
		return cal;
	}
	if (samples.size() == 1) {
		cal.slope = 1.0;
		cal.offset_ns = static_cast<int64_t>(samples.front().host_ns) -
		                static_cast<int64_t>(samples.front().provider_ns);
		cal.uncertainty_ns = max_residual_ns;
		cal.calibrated = true;
		return cal;
	}

	double mean_x = 0.0;
	double mean_y = 0.0;
	for (const auto& s : samples) {
		mean_x += static_cast<double>(s.provider_ns);
		mean_y += static_cast<double>(s.host_ns);
	}
	mean_x /= static_cast<double>(samples.size());
	mean_y /= static_cast<double>(samples.size());

	double num = 0.0;
	double den = 0.0;
	for (const auto& s : samples) {
		const double dx = static_cast<double>(s.provider_ns) - mean_x;
		const double dy = static_cast<double>(s.host_ns) - mean_y;
		num += dx * dy;
		den += dx * dx;
	}
	cal.slope = (den > 0.0) ? (num / den) : 1.0;
	if (cal.slope <= 0.5 || cal.slope >= 2.0) {
		cal.slope = 1.0;
	}
	const auto offset = mean_y - cal.slope * mean_x;
	if (!(offset >= -0x1p63 && offset < 0x1p63))
		return cal;
	cal.offset_ns = std::llround(offset);

	uint64_t max_err = 0;
	for (const auto& s : samples) {
		const auto predicted = cal.slope * static_cast<long double>(s.provider_ns) + cal.offset_ns;
		if (!(predicted >= 0 && predicted < 0x1p63L))
			return cal;
		const uint64_t err =
		        static_cast<uint64_t>(std::abs(std::llround(predicted) - static_cast<int64_t>(s.host_ns)));
		max_err = std::max(max_err, err);
	}
	cal.uncertainty_ns = max_err;
	cal.calibrated = max_err <= max_residual_ns;
	return cal;
}

void ClockCalibrator::add_sample(const std::string& domain, ClockSample sample) {
	auto& st = domains_[domain];
	if (!st.samples.empty()) {
		const auto& prev = st.samples.back();
		if (domain == "monotonic" &&
		    (sample.provider_ns == prev.provider_ns || sample.host_ns == prev.host_ns)) {
			st.samples.assign(1, sample);
			st.fit = {.epoch = st.fit.epoch + 1};
			return;
		}
		const auto dx = sample.provider_ns - prev.provider_ns;
		const auto dy = sample.host_ns - prev.host_ns;
		// A positive wall step can fit two samples exactly. Bound host drift to 1000 ppm.
		const auto drift = dx > dy ? dx - dy : dy - dx;
		const bool step = domain == "monotonic" && drift > dx / 1000 && drift - dx / 1000 > max_residual_ns_;
		if (sample.provider_ns < prev.provider_ns || sample.host_ns < prev.host_ns || step) {
			st.samples.clear();
			st.fit.epoch += 1;
		}
	}
	st.samples.push_back(sample);
	if (st.samples.size() > 16) {
		st.samples.pop_front();
	}
	st.fit = fit_samples(st.samples, st.fit.epoch, max_residual_ns_);
}

void ClockCalibrator::bump_epoch(const std::string& domain) {
	auto& st = domains_[domain];
	st.samples.clear();
	st.fit.epoch += 1;
	st.fit.calibrated = false;
}

ClockCalibration ClockCalibrator::calibration(const std::string& domain) const {
	auto it = domains_.find(domain);
	return it == domains_.end() ? ClockCalibration{} : it->second.fit;
}

void ClockCalibrator::apply(const std::string& domain, uint64_t raw_ns, v1::ClockStamp& out) const {
	out.set_domain(domain);
	out.set_raw_ns(raw_ns);
	auto it = domains_.find(domain);
	if (it == domains_.end()) {
		if (domain == "monotonic" && raw_ns <= INT64_MAX) {
			out.set_normalized_ns(static_cast<int64_t>(raw_ns));
			out.set_uncertainty_ns(0);
			out.set_calibration_epoch(1);
		} else {
			out.clear_normalized_ns();
			out.clear_uncertainty_ns();
			out.set_calibration_epoch(0);
		}
		return;
	}
	const auto& fit = it->second.fit;
	out.set_calibration_epoch(fit.epoch);
	const auto norm = fit.slope * static_cast<long double>(raw_ns) + fit.offset_ns;
	if (fit.calibrated && norm >= -0x1p63L && norm < 0x1p63L) {
		out.set_normalized_ns(std::llround(norm));
		out.set_uncertainty_ns(fit.uncertainty_ns);
	} else {
		out.clear_normalized_ns();
		out.clear_uncertainty_ns();
	}
}

ReorderWindow::ReorderWindow(uint64_t window_ns, size_t max_buffered)
    : window_ns_(window_ns), max_buffered_(max_buffered) {}

bool ReorderWindow::push(v1::Event event) {
	if (buffer_.size() >= max_buffered_) {
		return false;
	}
	const int64_t ts = event.stamp().has_normalized_ns() ? event.stamp().normalized_ns()
	                                                     : static_cast<int64_t>(event.stamp().raw_ns());
	buffer_.emplace(ts, std::move(event));
	return true;
}

std::vector<ReorderWindow::Output> ReorderWindow::drain_ready(int64_t now_ns) {
	std::vector<Output> ready;
	const int64_t cutoff = now_ns - static_cast<int64_t>(window_ns_);
	while (!buffer_.empty() && buffer_.begin()->first <= cutoff) {
		auto it = buffer_.begin();
		const bool late = it->first < watermark_ns_;
		ready.push_back({std::move(it->second), late});
		buffer_.erase(it);
	}
	if (cutoff > watermark_ns_) {
		watermark_ns_ = cutoff;
	}
	return ready;
}

std::vector<ReorderWindow::Output> ReorderWindow::flush_all() {
	std::vector<Output> ready;
	ready.reserve(buffer_.size());
	for (auto& [ts, ev] : buffer_) {
		const bool late = ts < watermark_ns_;
		ready.push_back({std::move(ev), late});
		watermark_ns_ = std::max(watermark_ns_, ts);
	}
	buffer_.clear();
	return ready;
}

}  // namespace etrace::causality
