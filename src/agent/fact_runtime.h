#pragma once

#include <atomic>

#include "agent/exporter/grpc.h"
#include "agent/policy/capture.h"
#include "agent/policy/control_loop.h"
#include "agent/source/fact_pipeline.h"
#include "agent/source/linux/source.h"
#include "agent/source/sdk_socket.h"
#include "platform/backoff.h"
#include "platform/spool.h"

namespace etrace::agent {

struct FactOptions {
	std::string cluster_tier;
	std::string job_id;
	std::string sdk_socket;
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
	bool triggers() const { return auto_followups || trigger_wait_ns || trigger_p99_ns || slo.enabled(); }
	void validate() const;
};
void decode_fields(config::Fields& f, FactOptions& o);

// The application owns the producer and shipper threads. After they join,
// finish() detaches the Linux sources before persisting remaining facts.
class FactRuntime final : private causality::IEventSink {
public:
	FactRuntime(FactOptions options, const grpcexp::Options& transport, std::string host, const std::string& dir,
	            int64_t max_bytes, const backoff::Policy& retry, Deps deps);
	void collect(std::stop_token stop);
	void ship(std::stop_token stop);
	void receive(std::stop_token stop);
	void receive_stalls(std::stop_token stop);
	void control(std::stop_token stop);
	void finish();
	void observe(const model::Batch& batch);
	bool saturated() const;
	uint64_t spool_bytes() const noexcept { return static_cast<uint64_t>(std::max<int64_t>(0, queue_.bytes())); }

private:
	causality::Status emit(causality::v1::Event event) override;
	causality::Status flush(std::stop_token stop) override;
	void heartbeat();
	void persist();
	void deliver_outcome(std::stop_token stop);
	void sample_clock();
	void report_loss(std::string reason, uint64_t count);
	void report_batch_loss(const causality::v1::FactBatch& batch, const std::string& reason);
	void submit_gap(causality::v1::CoverageGap gap);

	FactOptions options_;
	std::string host_;
	std::string proc_root_;
	std::string instance_;
	int64_t max_bytes_;
	backoff::Policy retry_;
	log::Logger log_;
	spool::Spool queue_;
	spool::Spool outcomes_;
	grpcexp::Exporter transport_;
	FactPipeline pipeline_;
	policy::ControlLoop controller_;
	policy::Capture capture_;
	policy::ProbeAccounting accounting_;
	std::atomic<bool> write_error_{false}, capture_allowed_{false}, policy_changed_{false};
	std::atomic<uint64_t> event_count_{0}, exported_bytes_{0};
	std::mutex telemetry_mutex_;
	causality::v1::CaptureTelemetry telemetry_;
	causality::v1::PlanAssignment feedback_;
	prometheus::Gauge& synced_;
	prometheus::Gauge& clock_error_;
	std::atomic<uint64_t> gaps_{0};
	prometheus::Family<prometheus::Histogram>& apply_latency_;
	prometheus::Counter& persisted_;
	prometheus::Counter& dropped_;
	prometheus::Counter& retries_;
	prometheus::Counter& sent_;
	prometheus::Gauge& state_;
	prometheus::Gauge& bpf_known_;
	std::unique_ptr<SdkSocket> socket_, coverage_;
	std::unique_ptr<linux_source::Source> source_;
};

}  // namespace etrace::agent
