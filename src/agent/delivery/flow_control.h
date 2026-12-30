#pragma once

#include <atomic>
#include <chrono>
#include <mutex>
#include <vector>

#include "platform/time.h"

#include "etrace/v1/ingest.pb.h"

namespace etrace::agent::delivery {

std::vector<etrace::v1::PushRequest> split_batch(etrace::v1::Batch& full, size_t limit, size_t& dropped);

enum class Pressure { normal, throttle, degraded, protected_stop };

class RecoveryBudget {
public:
	using Clock = std::chrono::steady_clock;
	explicit RecoveryBudget(uint64_t bytes_per_second);
	bool ready(Clock::time_point now);
	bool admit(Clock::time_point now, size_t bytes);
	uint64_t charged_bytes() const noexcept { return charged_.load(std::memory_order_relaxed); }

private:
	std::mutex mutex_;
	Clock::time_point next_{};
	const uint64_t rate_;
	std::atomic<uint64_t> charged_{0};
};

class FlowControl {
public:
	using Clock = std::chrono::steady_clock;
	explicit FlowControl(Clock::duration cooldown) : cooldown_(cooldown) {}
	Pressure update(Clock::time_point now, double pending, bool lost, bool emergency);

private:
	Clock::duration cooldown_;
	Clock::time_point high_{}, healthy_{};
	Pressure state_ = Pressure::normal;
};

}  // namespace etrace::agent::delivery
