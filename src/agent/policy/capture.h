#pragma once
#include <array>
#include <optional>
#include "agent/policy/control_loop.h"
#include "causality/v1/service.pb.h"

namespace etrace::agent::policy {
struct SloThresholds {
	uint64_t step_ns = 0, ttft_ns = 0, tpot_ns = 0;
	bool enabled() const { return step_ns || ttft_ns || tpot_ns; }
};
class Capture {
public:
	Capture(uint64_t wait_ns, uint64_t p99_ns, bool followups, SloThresholds slo = {});
	void arm(const causality::v1::PlanAssignment& assignment, int64_t now, const HistoryRing& history);
	void cancel();
	bool detect(causality::v1::FactBatch& batch, const HistoryRing& history, int64_t now);

private:
	struct Session {
		std::string id;
		uint64_t revision;
		int64_t begin, start, expiry;
		bool fired = false;
	};
	std::mutex mutex_;
	std::optional<Session> active_;
	int64_t cooldown_until_ = 0;
	uint64_t wait_ns_, p99_ns_;
	bool followups_;
	SloThresholds slo_;
	std::array<uint64_t, 100> samples_{};
	size_t count_ = 0;
	int64_t sample_start_ = 0;
};
}  // namespace etrace::agent::policy
