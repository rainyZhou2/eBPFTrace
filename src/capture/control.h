#pragma once

#include <nlohmann/json.hpp>

#include "agent/fact_runtime.h"
#include "capture/batch_tap.h"
#include "capture/local_plan.h"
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
	              LocalPlanStore& plans, const BatchTap& tap, log::Logger logger);
	~ControlServer();
	ControlServer(const ControlServer&) = delete;
	ControlServer& operator=(const ControlServer&) = delete;
	void serve(std::stop_token stop, agent::FactRuntime& facts);
	void update(const RuntimeSample& sample);
	void publish(std::stop_token stop, agent::FactRuntime& facts);
	doctor::CollectionBarrier& profile_barrier() { return profile_barrier_; }

private:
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
	doctor::CollectionBarrier profile_barrier_;
	std::atomic<uint64_t> published_{0}, failed_{0};
};

}  // namespace etrace::capture
