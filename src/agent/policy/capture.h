#pragma once
#include <deque>
#include <map>
#include <mutex>
#include <optional>
#include <vector>
#include "agent/policy/control_loop.h"
#include "causality/v1/service.pb.h"

namespace etrace::agent::policy {
struct SloThresholds {
	uint64_t step_ns = 0, ttft_ns = 0, tpot_ns = 0;
	bool enabled() const { return step_ns || ttft_ns || tpot_ns; }
};
enum class Delivery { persisted, exported, lost };
struct ProbeCounts {
	uint64_t events = 0, bytes = 0, losses = 0;
};

class ProbeAccounting {
public:
	void start(const causality::v1::PlanAssignment& grant);
	void bind(causality::v1::Event& event);
	void record(const causality::v1::FactBatch& batch, Delivery stage);
	ProbeCounts finish(const std::string& id);

private:
	std::mutex mutex_;
	std::string id_;
	std::vector<std::string> sources_;
	ProbeCounts counts_;
};

class Capture {
public:
	Capture(uint64_t wait_ns, uint64_t p99_ns, bool followups, SloThresholds slo = {}, std::string workload = {});
	void arm(const causality::v1::PlanAssignment& assignment, int64_t now, const HistoryRing& history);
	void cancel();
	bool detect(causality::v1::FactBatch& batch, const HistoryRing& history, int64_t now);

private:
	struct Session {
		std::string id;
		uint64_t revision;
		int64_t begin, start, expiry;
		std::string ref, comparison;
		uint64_t epoch, fence;
		bool fired = false;
	};
	std::mutex mutex_;
	std::optional<Session> active_;
	int64_t cooldown_until_ = 0;
	uint64_t wait_ns_, p99_ns_;
	bool followups_;
	SloThresholds slo_;
	struct Sample {
		int64_t time;
		uint64_t duration;
		causality::v1::EventId id;
	};
	std::map<std::string, std::deque<Sample>> samples_;
	std::string workload_;
};
}  // namespace etrace::agent::policy
