#pragma once

#include <array>

#include "platform/backoff.h"
#include "platform/spool.h"

namespace etrace::agent::delivery {
class RecoveryBudget;

// Owned by a single sender. The queue and the process-wide recovery budget outlive the sender.
class Dispatch {
public:
	explicit Dispatch(RecoveryBudget* recovery) : recovery_(recovery) {}
	std::optional<spool::Record> next(spool::Spool& queue, uint8_t framing = 0);
	void failed(const backoff::Policy& retry);
	void delivered();
	bool replaying() const { return replay_; }

private:
	using Clock = spool::Spool::Clock;
	struct Retry {
		Clock::time_point after{};
		int attempt = 0;
	};
	RecoveryBudget* recovery_;
	std::array<Retry, 2> retries_{};
	bool replay_ = false;
	unsigned live_ = 0;
};
}  // namespace etrace::agent::delivery
