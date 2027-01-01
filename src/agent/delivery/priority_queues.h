#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>

#include "agent/delivery/flow_control.h"

namespace etrace::agent::delivery {

enum class TrafficLane : uint8_t {
	control_and_gaps = 0,
	core_facts = 1,
	optional_details = 2,
	history_backfill = 3,
};

struct FourQueueConfig {
	size_t control_max_bytes = 4ULL << 20;
	size_t core_facts_max_bytes = 32ULL << 20;
	size_t optional_details_max_bytes = 16ULL << 20;
	size_t history_backfill_max_bytes = 64ULL << 20;
};

struct QueuedEnvelope {
	TrafficLane lane = TrafficLane::core_facts;
	std::string payload;
};

uint64_t stagger_recovery_delay_ms(std::string_view node_uid, uint64_t max_stagger_ms);
TrafficLane classify_fact_lane(bool is_control_or_gap, bool is_optional_detail, bool is_backfill) noexcept;

class FourQueueDispatcher {
public:
	explicit FourQueueDispatcher(FourQueueConfig cfg = {});

	bool enqueue(TrafficLane lane, std::string payload, Pressure pressure);
	bool admit_with_flow_control(FlowControl& flow, FlowControl::Clock::time_point now, double pending_ratio,
	                             bool lost, bool emergency, TrafficLane lane, std::string payload);
	std::optional<QueuedEnvelope> dequeue_next(bool allow_backfill);
	size_t lane_bytes(TrafficLane lane) const;
	bool unclosed_shutdown_marked() const noexcept { return unclosed_mark_.load(std::memory_order_acquire); }

private:
	struct LaneState {
		size_t cap_bytes = 0;
		size_t used_bytes = 0;
		std::deque<std::string> items;
	};

	mutable std::mutex mu_;
	std::array<LaneState, 4> lanes_{};
	size_t core_serve_streak_ = 0;
	std::atomic<bool> unclosed_mark_{false};
};

}  // namespace etrace::agent::delivery
