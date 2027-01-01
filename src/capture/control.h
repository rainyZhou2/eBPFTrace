#pragma once

#include <nlohmann/json.hpp>

#include "agent/fact_runtime.h"
#include "capture/batch_tap.h"
#include "capture/local_plan.h"
#include "platform/telemetry.h"
#include "recorder/io.h"

namespace etrace::capture {

struct Response {
	nlohmann::json body;
	recorder::io::File file;
};

Response request(std::stop_token stop, const std::string& path, const nlohmann::json& body);

struct RuntimeSample {
	uint64_t rss_bytes = 0, map_bytes = 0;
	uint32_t sample_percent = 0, linux_limit = 0;
	double cpu_cores = -1, bpf_cores = -1;
	std::string pressure = "normal";
	agent::policy::HostUsage host_budget;
};

class ControlServer {
public:
	ControlServer(const LocalConfig& config, const pb::CaptureMetadata& metadata, recorder::History& history,
	              LocalPlanStore& plans, const BatchTap& tap, log::Logger logger,
	              telemetry::Registry* registry = nullptr);
	~ControlServer();
	ControlServer(const ControlServer&) = delete;
	ControlServer& operator=(const ControlServer&) = delete;
	void serve(std::stop_token stop, agent::FactRuntime& facts);
	void update(const RuntimeSample& sample);
	void publish(std::stop_token stop, agent::FactRuntime& facts);
	void record_capture_stage(std::string_view stage, Duration elapsed);
	void record_solver_bytes(uint64_t read, uint64_t decoded, uint64_t result, uint64_t context);
	void record_local_result(std::string_view verdict);
	doctor::CollectionBarrier& profile_barrier() { return profile_barrier_; }

private:
	struct StageTiming {
		uint64_t count = 0;
		uint64_t sum_ns = 0;
		uint64_t max_ns = 0;
	};
	struct SolverBytes {
		uint64_t read = 0;
		uint64_t decoded = 0;
		uint64_t result = 0;
		uint64_t context = 0;
	};
	struct ResultTotals {
		uint64_t complete = 0;
		uint64_t partial = 0;
		uint64_t failed = 0;
		uint64_t profile_only = 0;
	};
	Response handle(const nlohmann::json& body, agent::FactRuntime& facts);
	const LocalConfig& config_;
	const pb::CaptureMetadata& metadata_;
	recorder::History& history_;
	LocalPlanStore& plans_;
	const BatchTap& tap_;
	log::Logger log_;
	recorder::io::File lock_, socket_;
	std::mutex usage_mutex_;
	RuntimeSample usage_;
	mutable std::mutex metrics_mutex_;
	std::map<std::string, StageTiming, std::less<>> stage_timings_;
	SolverBytes solver_bytes_;
	ResultTotals result_totals_;
	prometheus::Family<prometheus::Counter>* prom_capture_total_ = nullptr;
	prometheus::Family<prometheus::Histogram>* prom_capture_seconds_ = nullptr;
	prometheus::Family<prometheus::Counter>* prom_solver_bytes_ = nullptr;
	prometheus::Family<prometheus::Counter>* prom_result_total_ = nullptr;
	doctor::CollectionBarrier profile_barrier_;
	std::atomic<uint64_t> published_{0}, failed_{0}, no_recurrence_{0};
};

}  // namespace etrace::capture
