#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "agent/policy/capture.h"
#include "agent/source/fact_pipeline.h"
#include "platform/config.h"
#include "platform/time.h"

namespace etrace::agent {

struct FactBatchPolicy {
	size_t max_events = FactPipelineConfig::default_batch_events;
	size_t max_bytes = FactPipelineConfig::default_batch_bytes;
	Duration max_delay = 250ms;
	void validate() const;
};
void decode_fields(config::Fields& f, FactBatchPolicy& policy);

struct FactOptions {
	std::string cluster_tier;
	std::string job_id;
	std::string sdk_socket;
	uint32_t sdk_receive_batch = 1;
	FactBatchPolicy batch;
	std::string trusted_stall_socket;
	uint32_t trusted_stall_pid = 0;
	uint32_t storage_source_pid = 0;
	uint32_t sdk_peer_pid = 0;
	std::string clock_mode = "configured";
	std::string clock_file;
	bool auto_followups = false;
	Duration probe_cooldown = 5s;
	Duration max_probe_jitter{0};
	uint32_t max_active_sources = 8;
	size_t history_capacity = 256;
	policy::SloThresholds slo;
	uint64_t trigger_wait_ns = 0, trigger_p99_ns = 0;
	uint64_t max_rss_bytes = 0, max_map_bytes = 0, max_export_bytes_per_second = 0;
	double max_cpu_ratio = 0.25, max_bpf_cpu_ratio = 0.1;
	bool linux_events = false;
	uint32_t target_pid = 0;
	uint32_t events_per_second = 5000;
	uint64_t clock_error_ns = 1000000;
	bool adaptive = false;
	bool require_bpf_measurement = false;
	std::vector<std::string> allowed_probes;
	std::vector<std::string> startup_probes;
	std::string kill_file;
	std::optional<causality::v1::ProbeProfile> probe_profile;
	size_t trigger_reserve() const { return trigger_p99_ns ? 32768 : triggers() ? 1024 : 0; }
	size_t batch_bytes(int transport_limit) const;
	bool triggers() const { return auto_followups || trigger_wait_ns || trigger_p99_ns || slo.enabled(); }
	void validate() const;
};
void decode_fields(config::Fields& f, FactOptions& o);

}  // namespace etrace::agent
