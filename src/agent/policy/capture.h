#pragma once
#include <chrono>
#include <condition_variable>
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
enum class Delivery { persisted, archived, exported, lost };
struct ProbeCounts {
	uint64_t events = 0, bytes = 0, losses = 0;
	std::map<std::string, causality::v1::ProbeDelivery> deliveries;
};

class ProbeAccounting {
public:
	void start(const causality::v1::PlanAssignment& grant, const causality::v1::CapabilitySnapshot& catalog = {});
	void bind(causality::v1::Event& event);
	void reject(const std::string& id, const std::string& source);
	void record(const causality::v1::FactBatch& batch, Delivery stage);
	ProbeCounts finish(const std::string& id);
	void record_bpf(const std::string& id, const std::string& source, uint64_t cpu_ppm);
	void record_cpu(const std::string& id, const std::string& source, std::optional<uint64_t> cpu_ns);
	bool finalize(causality::v1::PlanOutcome& receipt, std::chrono::milliseconds timeout = 750ms);
	void published(const std::string& id);
	std::optional<causality::v1::PlanOutcome> correction();
	void ack_correction(const std::string& id);

private:
	std::mutex mutex_;
	std::string id_;
	std::map<std::string, std::string> versions_;
	bool closing_ = false;
	std::condition_variable drained_;
	ProbeCounts counts_;
	std::map<std::string, std::optional<uint64_t>> cpu_ns_;
	struct Pending {
		causality::v1::PlanOutcome receipt;
		ProbeCounts counts;
		bool published = false;
	};
	std::map<std::string, Pending> pending_;
	ProbeCounts close(std::unique_lock<std::mutex>& lock, const std::string& id, std::chrono::milliseconds timeout);
	ProbeCounts* lookup(const std::string& id);
};

class Capture {
public:
	Capture(uint64_t wait_ns, uint64_t p99_ns, bool followups, SloThresholds slo = {}, std::string workload = {});
	void arm(const causality::v1::PlanAssignment& assignment, int64_t now, const HistoryRing& history);
	void cancel();
	struct Intent {
		uint64_t generation;
		int64_t prepared_ns;
	};
	std::optional<Intent> prepare(causality::v1::FactBatch& batch, const HistoryRing& history, int64_t now);
	void commit(const Intent& intent);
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
	uint64_t generation_ = 0;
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
	struct Cohort {
		std::string digest;
		int64_t expires;
	};
	std::map<std::string, Cohort> cohorts_;
	void classify(causality::v1::FactBatch& batch, int64_t now);
	std::string workload_;
};
}  // namespace etrace::agent::policy
