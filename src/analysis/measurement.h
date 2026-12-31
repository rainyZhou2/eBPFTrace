#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "causality/interval_bounds.h"
#include "causality/v1/diagnosis.pb.h"
#include "causality/v1/events.pb.h"

namespace etrace::causality {

struct HalfOpenInterval {
	int64_t begin_ns = 0;
	int64_t end_ns = 0;
	bool operator==(const HalfOpenInterval&) const = default;
};

struct DeviceExposureInput {
	v1::Identity device;
	v1::Identity physical_device;
	HalfOpenInterval requested_window;
	std::vector<HalfOpenInterval> definite_blocked;
	std::vector<HalfOpenInterval> possible_blocked;
	std::vector<HalfOpenInterval> definite_work;
	std::vector<HalfOpenInterval> possible_work;
	std::vector<HalfOpenInterval> verified_coverage;
	std::vector<HalfOpenInterval> unverified_gaps;
	uint64_t gap_uncertainty_ns = 0;
	std::vector<std::string> blocker_sources;
};

struct DeviceExposureResult {
	v1::Identity device;
	v1::Identity physical_device;
	std::optional<uint64_t> lower_verified_ns;
	std::optional<uint64_t> upper_verified_ns;
	std::vector<HalfOpenInterval> unknown_slices;
	std::vector<std::string> blocker_sources;
};

struct AggregatedGpuExposure {
	bool valid = true;
	std::optional<uint64_t> lower_ns;
	std::optional<uint64_t> upper_ns;
	std::optional<double> lower_gpu_seconds;
	std::optional<double> upper_gpu_seconds;
	std::string rejection_reason;
};

struct L2DelayInput {
	uint64_t service_duration_ns = 0;
	std::optional<uint64_t> consumer_wait_span_ns;
	std::vector<uint64_t> gate_competitor_margins_ns;
	std::vector<uint64_t> healthy_controls_ns;
	bool mandatory_path_verified = true;
	bool has_unmodeled_gap = false;
	bool winner_verified = true;
};

struct L2DelayResult {
	std::string claim_level = "L1";
	std::optional<BoundedDuration> delay_bounds;
	std::optional<uint64_t> local_cap_ns;
	std::string rejection_reason;
};

struct ThreadWaitSlice {
	std::string host_id;
	std::string thread_id;
	uint64_t generation = 0;
	std::string clock_domain;
	uint64_t calibration_epoch = 0;
	HalfOpenInterval span;
};

struct ThreadBlockedSummary {
	uint64_t thread_ns = 0;
	std::optional<uint64_t> end_to_end_union_ns;
};

struct MeasurementSummary {
	std::optional<uint64_t> thread_blocked_ns;
	std::optional<BoundedDuration> device_exposed_wait_ns;
	std::optional<BoundedDuration> partition_exposed_wait_ns;
	std::vector<std::pair<v1::EventId, BoundedDuration>> attributable_target_delays;
	std::optional<int64_t> recoverable_benefit_ns;
};

DeviceExposureResult compute_device_exposure_bounds(const DeviceExposureInput& input);

AggregatedGpuExposure aggregate_physical_gpu_exposure(const std::vector<DeviceExposureResult>& devices);

L2DelayResult compute_l2_delay_bounds(const L2DelayInput& input);

std::optional<ThreadBlockedSummary> compute_thread_blocked_ns(const std::vector<ThreadWaitSlice>& slices);

MeasurementSummary summarize_measurements(const v1::Diagnosis& diagnosis,
                                          const v1::Simulation* validated_simulation = nullptr);

}  // namespace etrace::causality
