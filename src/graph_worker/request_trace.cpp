#include "graph_worker/request_trace.h"

#include <algorithm>
#include <tuple>
#include <utility>

namespace etrace::causality {

uint64_t RequestTraceRecord::total_duration_ns() const noexcept {
	if (total_end_mono_ns <= total_start_mono_ns)
		return 0;
	return static_cast<uint64_t>(total_end_mono_ns - total_start_mono_ns);
}

uint64_t RequestTraceRecord::covered_union_ns() const {
	std::vector<std::pair<int64_t, int64_t>> intervals;
	intervals.reserve(spans.size());
	for (const auto& span : spans) {
		const int64_t left = std::max(total_start_mono_ns, span.start_mono_ns);
		const int64_t right = std::min(total_end_mono_ns, span.end_mono_ns);
		if (left < right)
			intervals.emplace_back(left, right);
	}
	if (intervals.empty())
		return 0;
	std::ranges::sort(intervals, [](const auto& a, const auto& b) {
		return std::tie(a.first, a.second) < std::tie(b.first, b.second);
	});
	uint64_t total = 0;
	int64_t cur_l = intervals.front().first;
	int64_t cur_r = intervals.front().second;
	for (size_t i = 1; i < intervals.size(); ++i) {
		if (intervals[i].first <= cur_r) {
			cur_r = std::max(cur_r, intervals[i].second);
		} else {
			total += static_cast<uint64_t>(cur_r - cur_l);
			cur_l = intervals[i].first;
			cur_r = intervals[i].second;
		}
	}
	total += static_cast<uint64_t>(cur_r - cur_l);
	return total;
}

uint64_t RequestTraceRecord::unaccounted_ns() const {
	const uint64_t total = total_duration_ns();
	const uint64_t covered = covered_union_ns();
	return total > covered ? total - covered : 0;
}

double RequestTraceRecord::read_amplification() const {
	uint64_t logical = 0;
	uint64_t physical = 0;
	bool saw_read_span = false;
	for (const auto& span : spans) {
		if (span.stage != RequestStage::read_scope)
			continue;
		saw_read_span = true;
		if (!span.read_stats_known)
			return -1.0;
		logical += span.logical_bytes;
		physical += span.physical_read_bytes;
	}
	if (!saw_read_span)
		return 0.0;
	return static_cast<double>(physical) / static_cast<double>(std::max<uint64_t>(1, logical));
}

BoundedSlowWindowRing::BoundedSlowWindowRing(size_t capacity, uint64_t slow_threshold_ns)
    : capacity_(std::max<size_t>(1, capacity)), slow_threshold_ns_(slow_threshold_ns) {}

void BoundedSlowWindowRing::record(RequestTraceRecord entry) {
	if (!entry.failed && entry.total_duration_ns() < slow_threshold_ns_)
		return;
	std::lock_guard lock(mu_);
	if (ring_.size() >= capacity_) {
		ring_.pop_front();
		overflow_.fetch_add(1, std::memory_order_relaxed);
	}
	ring_.push_back(std::move(entry));
}

std::vector<RequestTraceRecord> BoundedSlowWindowRing::snapshot() const {
	std::lock_guard lock(mu_);
	return {ring_.begin(), ring_.end()};
}

uint64_t BoundedSlowWindowRing::overflow_count() const noexcept {
	return overflow_.load(std::memory_order_relaxed);
}

}  // namespace etrace::causality
