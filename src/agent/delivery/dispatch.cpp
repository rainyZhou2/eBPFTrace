#include "agent/delivery/dispatch.h"

#include <algorithm>

#include "agent/delivery/flow_control.h"

namespace etrace::agent::delivery {
namespace {
constexpr unsigned live_burst = 4;
constexpr auto backlog_age = std::chrono::seconds(10);
}  // namespace

std::optional<spool::Record> Dispatch::next(spool::Spool& queue, uint8_t framing) {
	const auto now = Clock::now();
	if (!recovery_)
		return now >= retries_[0].after ? queue.peek() : std::nullopt;
	for (const bool replay : {live_ >= live_burst, live_ < live_burst}) {
		if (now < retries_[replay].after || (replay && !recovery_->ready(now)))
			continue;
		replay_ = replay;
		auto record = queue.peek(replay ? spool::Spool::Lane::backlog : spool::Spool::Lane::recent,
		                         now - backlog_age);
		if (!record)
			continue;
		if (replay && !recovery_->admit(Clock::now(), record->data.size() + framing))
			continue;
		live_ = replay ? 0 : std::min(live_burst, live_ + 1);
		return record;
	}
	return {};
}

void Dispatch::failed(const backoff::Policy& retry) {
	auto& lane = retries_[replay_];
	lane.after = Clock::now() + retry.delay(lane.attempt);
	lane.attempt = std::min(30, lane.attempt + 1);
}

void Dispatch::delivered() {
	retries_[replay_] = {};
}
}  // namespace etrace::agent::delivery
