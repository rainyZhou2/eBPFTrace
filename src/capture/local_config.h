#pragma once

#include "agent/fact_options.h"
#include "agent/policy/host_budget.h"
#include "agent/source/offcpu/options.h"
#include "capture/static_grant.h"
#include "recorder/history.h"

namespace etrace::capture {

struct Control {
	std::string socket;
	std::vector<uint32_t> allowed_uids;
	std::optional<uint32_t> group;
};

struct Baseline {
	Duration interval = 1s, min_block = 2ms;
	int sample_percent = 5, chain_depth = 1;
	bool user_stacks = false, gpu_host_wait = false, gpu_launches = false;
};

struct RollingPpmPolicy {
	bool enabled = false;
	uint32_t base_ppm = 6000;
	uint32_t enhanced_ppm = 50000;
	uint32_t reserve_ppm = 1000;
	uint32_t max_duration_s = 30;
	void validate() const;
};
void decode_fields(config::Fields& fields, RollingPpmPolicy& p);

struct Incident {
	bool enabled = false;
	Duration before = 120s, after = 30s, max_probe_ttl = 20s;
	uint32_t max_rounds = 1, max_active_per_host = 1, max_incidents_per_hour = 6;
	uint64_t min_free_bytes = 1ULL << 30;
	RollingPpmPolicy rolling_ppm;
};

struct LocalConfig {
	std::string schema, host_id, tenant, digest;
	Control control;
	Baseline baseline;
	agent::FactOptions facts;
	Incident incident;
	StaticGrantPolicy static_grant;
	agent::policy::HostBudgetConfig host_budget;
	recorder::HistoryOptions recorder;
	uint64_t wal_bytes_total = 128 << 20;
	uint32_t concurrent_solves = 1;
	agent::offcpu::Options profile() const;
	size_t frame_limit() const;
	int64_t fact_wal() const;
	agent::policy::HostResources host_demand() const;
	void validate();
};

void decode_fields(config::Fields& fields, LocalConfig& c);
agent::policy::HostBudgetConfig standalone_budget(std::string_view raw);
void constrain_profile(const agent::policy::HostBudgetConfig& budget, Duration interval,
                       agent::offcpu::Options& profile, agent::FactOptions* facts = nullptr);
LocalConfig parse_local(std::string_view raw);

}  // namespace etrace::capture
