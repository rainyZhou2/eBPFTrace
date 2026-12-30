#pragma once

#include <chrono>
#include <vector>

#include "etrace/v1/ingest.pb.h"

namespace etrace::agent::delivery {

std::vector<etrace::v1::PushRequest> split_batch(etrace::v1::Batch& full, size_t limit, size_t& dropped);

enum class Pressure { normal, throttle, degraded, protected_stop };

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
