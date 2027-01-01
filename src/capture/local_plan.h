#pragma once

#include <atomic>
#include <deque>
#include <mutex>
#include <semaphore>

#include "platform/log.h"
#include "platform/time.h"

#include "capture/local_config.h"
#include "capture/static_grant.h"
#include "core/causality/rolling_budget.h"

namespace etrace::capture {

struct CaptureStageTiming {
	uint64_t count = 0;
	uint64_t sum_ns = 0;
	uint64_t max_ns = 0;

	static CaptureStageTiming sample(Duration elapsed);
	void merge(const CaptureStageTiming& other);
};

class LocalPlanStore {
public:
	struct Timings {
		CaptureStageTiming trigger_to_pin;
		CaptureStageTiming plan_to_active;
	};
	LocalPlanStore(const LocalConfig& config, recorder::History& history, log::Logger logger,
	               const recorder::pb::CaptureMetadata& target = {});
	void committed(const causality::v1::FactBatch& batch);
	void work(std::stop_token stop);
	causality::v1::PlanAssignment current(const causality::v1::PlanRequest& request);
	void outcome(const causality::v1::PlanOutcome& outcome);
	void cancel();
	void pressure(bool high);
	uint64_t rejected() const { return rejected_.load(); }
	uint64_t triggered() const { return triggered_.load(); }
	uint64_t coalesced() const { return coalesced_.load(); }
	uint64_t withdrawn() const { return withdrawn_.load(); }
	Timings timings() const;
	bool reserve_rolling_budget(const std::string& plan_key, uint64_t generation, int64_t now_s,
	                            uint32_t duration_s);
	uint64_t rolling_spent_ppm_s(int64_t now_s, int64_t window_s) const;

private:
	using Clock = std::chrono::steady_clock;
	using Assignment = causality::v1::PlanAssignment;
	struct Task {
		std::string id;
		std::vector<causality::v1::FactBatch> facts;
		causality::v1::DiagnosisRequest request;
		uint64_t generation;
	};
	void propose(const Task& task, std::stop_token stop);
	void persist(const Assignment& grant);
	void revoke(const std::string& expected);
	Assignment checked();
	const LocalConfig& config_;
	StaticGrantGate permits_;
	causality::RollingPpmBudget rolling_budget_;
	recorder::History& history_;
	log::Logger log_;
	mutable std::mutex mutex_;
	std::atomic<uint64_t> rejected_{0}, triggered_{0}, coalesced_{0}, withdrawn_{0};
	Timings timings_;
	bool pressure_ = false;
	uint64_t generation_ = 0;
	Assignment grant_;
	std::string permit_id_;
	Clock::time_point deadline_{}, grant_issued_at_{};
	std::optional<Task> task_;
	size_t bytes_ = 0, events_ = 0;
	std::deque<causality::v1::FactBatch> evidence_;
	std::deque<std::pair<int64_t, std::string>> incidents_;
	bool applied_ = false;
	std::binary_semaphore changes_{1};
};

}  // namespace etrace::capture
