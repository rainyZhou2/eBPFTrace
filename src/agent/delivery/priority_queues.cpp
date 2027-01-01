#include "agent/delivery/priority_queues.h"

#include <charconv>

#include "platform/digest.h"

namespace etrace::agent::delivery {

uint64_t stagger_recovery_delay_ms(std::string_view node_uid, uint64_t max_stagger_ms) {
	if (max_stagger_ms == 0)
		return 0;
	const auto hex = sha256_hex(node_uid);
	uint64_t prefix = 0;
	std::from_chars(hex.data(), hex.data() + 16, prefix, 16);
	return prefix % max_stagger_ms;
}

TrafficLane classify_fact_lane(bool is_control_or_gap, bool is_optional_detail, bool is_backfill) noexcept {
	if (is_control_or_gap)
		return TrafficLane::control_and_gaps;
	if (is_backfill)
		return TrafficLane::history_backfill;
	if (is_optional_detail)
		return TrafficLane::optional_details;
	return TrafficLane::core_facts;
}

FourQueueDispatcher::FourQueueDispatcher(FourQueueConfig cfg) {
	lanes_[0].cap_bytes = cfg.control_max_bytes;
	lanes_[1].cap_bytes = cfg.core_facts_max_bytes;
	lanes_[2].cap_bytes = cfg.optional_details_max_bytes;
	lanes_[3].cap_bytes = cfg.history_backfill_max_bytes;
}

bool FourQueueDispatcher::enqueue(TrafficLane lane, std::string payload, Pressure pressure) {
	const size_t idx = static_cast<size_t>(lane);
	if (idx >= lanes_.size())
		return false;
	if (lane == TrafficLane::history_backfill && pressure != Pressure::normal)
		return false;
	if (lane == TrafficLane::optional_details &&
	    (pressure == Pressure::degraded || pressure == Pressure::protected_stop))
		return false;
	if (lane == TrafficLane::core_facts && pressure == Pressure::protected_stop)
		return false;

	std::lock_guard lock(mu_);
	auto& slot = lanes_[idx];
	if (payload.size() > slot.cap_bytes || slot.used_bytes > slot.cap_bytes - payload.size()) {
		if (lane == TrafficLane::control_and_gaps)
			unclosed_mark_.store(true, std::memory_order_release);
		return false;
	}
	slot.used_bytes += payload.size();
	slot.items.push_back(std::move(payload));
	return true;
}

bool FourQueueDispatcher::admit_with_flow_control(FlowControl& flow, FlowControl::Clock::time_point now,
                                                  double pending_ratio, bool lost, bool emergency, TrafficLane lane,
                                                  std::string payload) {
	const auto pressure = flow.update(now, pending_ratio, lost, emergency);
	return enqueue(lane, std::move(payload), pressure);
}

std::optional<QueuedEnvelope> FourQueueDispatcher::dequeue_next(bool allow_backfill) {
	std::lock_guard lock(mu_);
	auto pop_lane = [&](TrafficLane lane) -> std::optional<QueuedEnvelope> {
		auto& slot = lanes_[static_cast<size_t>(lane)];
		if (slot.items.empty())
			return std::nullopt;
		auto data = std::move(slot.items.front());
		slot.items.pop_front();
		slot.used_bytes -= data.size();
		return QueuedEnvelope{.lane = lane, .payload = std::move(data)};
	};

	if (auto ctrl = pop_lane(TrafficLane::control_and_gaps))
		return ctrl;

	if (!lanes_[1].items.empty() && (core_serve_streak_ < 4 || lanes_[2].items.empty())) {
		++core_serve_streak_;
		return pop_lane(TrafficLane::core_facts);
	}
	if (!lanes_[2].items.empty()) {
		core_serve_streak_ = 0;
		return pop_lane(TrafficLane::optional_details);
	}
	if (auto core = pop_lane(TrafficLane::core_facts))
		return core;
	if (allow_backfill)
		return pop_lane(TrafficLane::history_backfill);
	return std::nullopt;
}

size_t FourQueueDispatcher::lane_bytes(TrafficLane lane) const {
	const size_t idx = static_cast<size_t>(lane);
	if (idx >= lanes_.size())
		return 0;
	std::lock_guard lock(mu_);
	return lanes_[idx].used_bytes;
}

}  // namespace etrace::agent::delivery
