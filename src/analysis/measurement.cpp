#include "analysis/measurement.h"

#include <algorithm>
#include <limits>
#include <map>
#include <set>
#include <tuple>

#include "core/causality/facts.h"

namespace etrace::causality {
namespace {

uint64_t span_length(HalfOpenInterval s) noexcept {
	if (s.begin_ns >= s.end_ns) {
		return 0;
	}
	return static_cast<uint64_t>(s.end_ns) - static_cast<uint64_t>(s.begin_ns);
}

std::vector<HalfOpenInterval> normalize_intervals(const std::vector<HalfOpenInterval>& raw,
                                                  std::optional<HalfOpenInterval> clip = std::nullopt) {
	std::vector<HalfOpenInterval> valid_spans;
	valid_spans.reserve(raw.size());
	for (auto s : raw) {
		if (clip) {
			s.begin_ns = std::max(s.begin_ns, clip->begin_ns);
			s.end_ns = std::min(s.end_ns, clip->end_ns);
		}
		if (s.begin_ns < s.end_ns) {
			valid_spans.push_back(s);
		}
	}
	std::sort(valid_spans.begin(), valid_spans.end(), [](const HalfOpenInterval& a, const HalfOpenInterval& b) {
		return std::tie(a.begin_ns, a.end_ns) < std::tie(b.begin_ns, b.end_ns);
	});
	std::vector<HalfOpenInterval> merged;
	merged.reserve(valid_spans.size());
	for (const auto& s : valid_spans) {
		if (merged.empty() || merged.back().end_ns < s.begin_ns) {
			merged.push_back(s);
		} else {
			merged.back().end_ns = std::max(merged.back().end_ns, s.end_ns);
		}
	}
	return merged;
}

std::vector<HalfOpenInterval> intersect_intervals(const std::vector<HalfOpenInterval>& a,
                                                  const std::vector<HalfOpenInterval>& b) {
	std::vector<HalfOpenInterval> out;
	size_t i = 0;
	size_t j = 0;
	while (i < a.size() && j < b.size()) {
		const int64_t lo = std::max(a[i].begin_ns, b[j].begin_ns);
		const int64_t hi = std::min(a[i].end_ns, b[j].end_ns);
		if (lo < hi) {
			out.push_back({lo, hi});
		}
		if (a[i].end_ns < b[j].end_ns) {
			++i;
		} else {
			++j;
		}
	}
	return out;
}

std::vector<HalfOpenInterval> subtract_intervals(const std::vector<HalfOpenInterval>& base,
                                                 const std::vector<HalfOpenInterval>& mask) {
	std::vector<HalfOpenInterval> out;
	size_t j = 0;
	for (const auto& s : base) {
		int64_t cursor = s.begin_ns;
		while (j < mask.size() && mask[j].end_ns <= cursor) {
			++j;
		}
		size_t k = j;
		while (k < mask.size() && mask[k].begin_ns < s.end_ns) {
			if (cursor < mask[k].begin_ns) {
				out.push_back({cursor, mask[k].begin_ns});
			}
			cursor = std::max(cursor, mask[k].end_ns);
			if (cursor >= s.end_ns) {
				break;
			}
			++k;
		}
		if (cursor < s.end_ns) {
			out.push_back({cursor, s.end_ns});
		}
	}
	return out;
}

std::optional<uint64_t> total_length(const std::vector<HalfOpenInterval>& spans) noexcept {
	uint64_t sum = 0;
	for (const auto& s : spans) {
		const uint64_t len = span_length(s);
		if (len > std::numeric_limits<uint64_t>::max() - sum) {
			return std::nullopt;
		}
		sum += len;
	}
	return sum;
}

HalfOpenInterval expand_gap(HalfOpenInterval gap, uint64_t eps_ns, HalfOpenInterval bounds) noexcept {
	// The difference of two signed timestamps can span the entire uint64_t range.
	const auto lo = span_length({bounds.begin_ns, gap.begin_ns}) > eps_ns
	                        ? static_cast<int64_t>(static_cast<uint64_t>(gap.begin_ns) - eps_ns)
	                        : bounds.begin_ns;
	const auto hi = span_length({gap.end_ns, bounds.end_ns}) > eps_ns
	                        ? static_cast<int64_t>(static_cast<uint64_t>(gap.end_ns) + eps_ns)
	                        : bounds.end_ns;
	return {lo, hi};
}

}  // namespace

DeviceExposureResult compute_device_exposure_bounds(const DeviceExposureInput& input) {
	DeviceExposureResult out;
	out.device = input.device;
	out.physical_device = input.physical_device.ByteSizeLong() > 0 ? input.physical_device : input.device;
	out.blocker_sources = input.blocker_sources;
	std::sort(out.blocker_sources.begin(), out.blocker_sources.end());
	out.blocker_sources.erase(std::unique(out.blocker_sources.begin(), out.blocker_sources.end()),
	                          out.blocker_sources.end());

	if (input.requested_window.begin_ns >= input.requested_window.end_ns) {
		return out;
	}

	const auto window_set = std::vector<HalfOpenInterval>{input.requested_window};
	auto covered = normalize_intervals(input.verified_coverage, input.requested_window);
	if (!input.unverified_gaps.empty()) {
		std::vector<HalfOpenInterval> expanded;
		expanded.reserve(input.unverified_gaps.size());
		for (const auto& g : input.unverified_gaps) {
			if (g.begin_ns < g.end_ns) {
				expanded.push_back(expand_gap(g, input.gap_uncertainty_ns, input.requested_window));
			}
		}
		covered = subtract_intervals(covered, normalize_intervals(expanded, input.requested_window));
	}
	out.unknown_slices = subtract_intervals(window_set, covered);

	const auto b_minus = normalize_intervals(input.definite_blocked, input.requested_window);
	const auto b_plus = normalize_intervals(input.possible_blocked, input.requested_window);
	if (covered.empty() || b_plus.empty() || !subtract_intervals(b_minus, b_plus).empty()) {
		return out;
	}

	const auto w_minus = normalize_intervals(input.definite_work, input.requested_window);
	const auto w_plus = normalize_intervals(input.possible_work, input.requested_window);
	const auto potential = intersect_intervals(b_plus, covered);
	if (potential.empty() || !subtract_intervals(w_minus, w_plus).empty()) {
		return out;
	}

	const auto lower_slices = subtract_intervals(intersect_intervals(b_minus, covered), w_plus);
	out.lower_verified_ns = total_length(lower_slices);

	if (out.unknown_slices.empty()) {
		const auto upper_slices = subtract_intervals(potential, w_minus);
		const auto upper = total_length(upper_slices);
		if (out.lower_verified_ns && upper && *out.lower_verified_ns <= *upper) {
			out.upper_verified_ns = upper;
		} else {
			out.lower_verified_ns.reset();
		}
	}
	return out;
}

AggregatedGpuExposure aggregate_physical_gpu_exposure(const std::vector<DeviceExposureResult>& devices) {
	AggregatedGpuExposure out;
	std::set<ResourceKey> seen_physical;
	uint64_t lower_sum = 0;
	uint64_t upper_sum = 0;
	bool any_measured = false;
	bool all_upper_closed = true;

	for (const auto& item : devices) {
		if (item.device.kind() == "gpu_partition" || item.physical_device.kind() == "gpu_partition") {
			out.valid = false;
			out.rejection_reason = "mixed_physical_and_partition_scope";
			return out;
		}
		if (item.device.kind() != "gpu") {
			out.valid = false;
			out.rejection_reason = "unsupported_device_kind";
			return out;
		}
		const auto& phys = item.physical_device.ByteSizeLong() > 0 ? item.physical_device : item.device;
		if (!stable(item.device) || !stable(phys) || key(item.device) != key(phys) ||
		    !seen_physical.insert(key(phys)).second) {
			out.valid = false;
			out.rejection_reason = "duplicate_or_unstable_physical_device";
			return out;
		}
		if (item.upper_verified_ns &&
		    (!item.lower_verified_ns || *item.lower_verified_ns > *item.upper_verified_ns)) {
			out.valid = false;
			out.rejection_reason = "exposure_bounds_conflict";
			return out;
		}
		if (!item.lower_verified_ns.has_value()) {
			all_upper_closed = false;
			continue;
		}
		any_measured = true;
		if (*item.lower_verified_ns > std::numeric_limits<uint64_t>::max() - lower_sum) {
			out.valid = false;
			out.rejection_reason = "exposure_overflow";
			return out;
		}
		lower_sum += *item.lower_verified_ns;
		if (!item.upper_verified_ns.has_value() || !item.unknown_slices.empty()) {
			all_upper_closed = false;
		} else {
			if (*item.upper_verified_ns > std::numeric_limits<uint64_t>::max() - upper_sum) {
				out.valid = false;
				out.rejection_reason = "exposure_overflow";
				return out;
			}
			upper_sum += *item.upper_verified_ns;
		}
	}

	if (any_measured) {
		out.lower_ns = lower_sum;
		out.lower_gpu_seconds = static_cast<double>(lower_sum) / 1e9;
		if (all_upper_closed) {
			out.upper_ns = upper_sum;
			out.upper_gpu_seconds = static_cast<double>(upper_sum) / 1e9;
		}
	}
	return out;
}

L2DelayResult compute_l2_delay_bounds(const L2DelayInput& input) {
	L2DelayResult out;
	if (!input.mandatory_path_verified) {
		out.rejection_reason = "unverified_mandatory_path";
		return out;
	}
	if (input.has_unmodeled_gap) {
		out.rejection_reason = "unmodeled_time_gap";
		return out;
	}
	if (!input.winner_verified) {
		out.rejection_reason = "missing_winner_evidence";
		return out;
	}
	if (input.service_duration_ns == 0) {
		out.rejection_reason = "zero_service_duration";
		return out;
	}
	if (!input.consumer_wait_span_ns.has_value()) {
		out.rejection_reason = "missing_consumer_wait_span";
		return out;
	}
	uint64_t cap = std::min(input.service_duration_ns, *input.consumer_wait_span_ns);
	for (uint64_t margin : input.gate_competitor_margins_ns) {
		if (margin == 0) {
			out.rejection_reason = "zero_competitor_margin";
			return out;
		}
		cap = std::min(cap, margin);
	}
	if (cap == 0) {
		out.rejection_reason = "zero_local_cap";
		return out;
	}
	out.local_cap_ns = cap;

	if (input.healthy_controls_ns.empty()) {
		out.rejection_reason = "missing_healthy_controls";
		return out;
	}
	if (input.healthy_controls_ns.size() > 64) {
		out.local_cap_ns.reset();
		out.rejection_reason = "control_limit_exceeded";
		return out;
	}

	uint64_t min_h = std::numeric_limits<uint64_t>::max();
	uint64_t max_h = 0;
	for (uint64_t h : input.healthy_controls_ns) {
		if (h >= input.service_duration_ns) {
			out.rejection_reason = "non_faster_control";
			return out;
		}
		min_h = std::min(min_h, h);
		max_h = std::max(max_h, h);
	}

	const uint64_t delay_low = std::min(cap, input.service_duration_ns - max_h);
	const uint64_t delay_high = std::min(cap, input.service_duration_ns - min_h);
	out.claim_level = "L2";
	out.delay_bounds = BoundedDuration{.lower_ns = delay_low, .upper_ns = delay_high};
	return out;
}

std::optional<ThreadBlockedSummary> compute_thread_blocked_ns(const std::vector<ThreadWaitSlice>& slices) {
	if (slices.empty()) {
		return std::nullopt;
	}
	using ThreadKey = std::tuple<std::string, std::string, uint64_t>;
	using ClockKey = std::pair<std::string, uint64_t>;

	std::map<ThreadKey, std::vector<HalfOpenInterval>> per_thread;
	std::map<ThreadKey, ClockKey> thread_clocks;
	std::optional<ClockKey> global_clock;
	bool comparable_across_threads = true;
	std::vector<HalfOpenInterval> all_spans;

	for (const auto& s : slices) {
		if (s.host_id.empty() || s.thread_id.empty() || s.clock_domain.empty() ||
		    s.span.begin_ns > s.span.end_ns) {
			return std::nullopt;
		}
		const ThreadKey tk{s.host_id, s.thread_id, s.generation};
		const ClockKey ck{s.clock_domain, s.calibration_epoch};
		const auto [it, inserted] = thread_clocks.emplace(tk, ck);
		if (!inserted && it->second != ck) {
			return std::nullopt;
		}
		if (!global_clock) {
			global_clock = ck;
		} else if (*global_clock != ck) {
			comparable_across_threads = false;
		}
		if (s.span.begin_ns < s.span.end_ns) {
			per_thread[tk].push_back(s.span);
			all_spans.push_back(s.span);
		}
	}

	uint64_t thread_sum = 0;
	for (const auto& [_, spans] : per_thread) {
		const auto len = total_length(normalize_intervals(spans));
		if (!len || *len > std::numeric_limits<uint64_t>::max() - thread_sum) {
			return std::nullopt;
		}
		thread_sum += *len;
	}

	ThreadBlockedSummary out;
	out.thread_ns = thread_sum;
	if (comparable_across_threads) {
		out.end_to_end_union_ns = total_length(normalize_intervals(all_spans));
	}
	return out;
}

MeasurementSummary summarize_measurements(const v1::Diagnosis& diagnosis, const v1::Simulation* validated_simulation) {
	MeasurementSummary out;
	if (diagnosis.has_thread_blocked_ns()) {
		out.thread_blocked_ns = diagnosis.thread_blocked_ns();
	}
	if (diagnosis.has_peer_gpu_impact_ns()) {
		BoundedDuration d{.lower_ns = diagnosis.peer_gpu_impact_ns(), .upper_ns = std::nullopt};
		if (diagnosis.has_peer_gpu_impact_upper_ns()) {
			d.upper_ns = diagnosis.peer_gpu_impact_upper_ns();
		}
		out.device_exposed_wait_ns = d;
	}
	if (diagnosis.has_peer_partition_impact_ns()) {
		BoundedDuration d{.lower_ns = diagnosis.peer_partition_impact_ns(), .upper_ns = std::nullopt};
		if (diagnosis.has_peer_partition_impact_upper_ns()) {
			d.upper_ns = diagnosis.peer_partition_impact_upper_ns();
		}
		out.partition_exposed_wait_ns = d;
	}
	if (!diagnosis.truncated()) {
		for (const auto& target : diagnosis.impact_summary().targets()) {
			if (target.strongest_claim() == "L2" && target.has_delay_ns()) {
				BoundedDuration bounds{.lower_ns = target.delay_ns().lower_ns(),
				                       .upper_ns = std::nullopt};
				if (target.delay_ns().has_upper_ns()) {
					bounds.upper_ns = target.delay_ns().upper_ns();
				}
				out.attributable_target_delays.emplace_back(target.target(), bounds);
			}
		}
	}
	if (validated_simulation && validated_simulation->rejection_reasons().empty() &&
	    validated_simulation->has_signed_delta_ns() && !validated_simulation->validation_ref().empty()) {
		out.recoverable_benefit_ns = validated_simulation->signed_delta_ns();
	}
	return out;
}

}  // namespace etrace::causality
