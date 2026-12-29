#pragma once

#include <chrono>
#include <deque>
#include <map>
#include <mutex>
#include <string>
#include <vector>

#include "agent/policy/cai.h"
#include "causality/v1/diagnosis.pb.h"
#include "causality/v1/events.pb.h"
#include "core/causality/contracts.h"

namespace etrace::agent::policy {

// Bounded history ring retaining recent baseline evidence for post-trigger inspection.
class HistoryRing {
public:
	explicit HistoryRing(size_t capacity = 4096) : capacity_(capacity) {}

	void push(causality::v1::Event event);
	std::vector<causality::v1::Event> snapshot() const;
	size_t size() const;

private:
	size_t capacity_;
	mutable std::mutex mu_;
	std::deque<causality::v1::Event> ring_;
};

// Connects ProbePlan triggers -> CaiController -> IEventSource::reconfigure()
// with dependency-closure enforcement and kill-switch support (SPEC §11).
class ControlLoop {
public:
	explicit ControlLoop(CaiBudget budget = {}, size_t history_capacity = 4096);

	void register_source(std::string name, causality::IEventSource* source);
	void record_baseline_event(causality::v1::Event event);

	CaiAction apply_plan(std::chrono::steady_clock::time_point now, const causality::v1::ProbePlan& plan,
	                     const CaiTelemetry& telemetry);
	CaiAction step(std::chrono::steady_clock::time_point now, const CaiTelemetry& telemetry);
	CaiAction kill(std::chrono::steady_clock::time_point now);

	const HistoryRing& history() const noexcept { return history_; }
	CaiState state() const noexcept { return cai_.state(); }
	bool queue_limited() const noexcept { return cai_.queue_limited(); }

private:
	void push_policy(const CaiAction& action, std::chrono::steady_clock::time_point now, uint32_t ttl = 0);
	std::chrono::steady_clock::time_point blocked_until_{};

	CaiBudget budget_;
	CaiController cai_;
	HistoryRing history_;
	std::map<std::string, causality::IEventSource*> sources_;
	uint64_t policy_epoch_ = 0;
};

}  // namespace etrace::agent::policy
