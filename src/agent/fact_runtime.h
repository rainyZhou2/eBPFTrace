#pragma once

#include <atomic>

#include "agent/exporter/grpc.h"
#include "agent/fact_options.h"
#include "agent/policy/capture.h"
#include "agent/policy/control_loop.h"
#include "agent/source/fact_pipeline.h"
#include "agent/source/linux/source.h"
#include "agent/source/sdk_socket.h"
#include "platform/backoff.h"
#include "platform/spool.h"

namespace etrace::agent {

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
	void observe(model::Batch& batch);
	bool saturated() const;
	uint64_t spool_bytes() const noexcept;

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
	prometheus::Gauge& queue_limited_;
	std::unique_ptr<SdkSocket> socket_, coverage_;
	std::unique_ptr<linux_source::Source> source_;
};

}  // namespace etrace::agent
