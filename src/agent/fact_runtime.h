#pragma once

#include <atomic>
#include <condition_variable>
#include <functional>

#include "agent/delivery/facts.h"
#include "agent/delivery/mirror.h"
#include "agent/fact_options.h"
#include "agent/plugin.h"
#include "agent/policy/activation_permit.h"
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
	FactRuntime(FactOptions options, std::unique_ptr<delivery::Facts> transport, std::string host,
	            const std::string& dir, int64_t max_bytes, const backoff::Policy& retry, Deps deps,
	            delivery::Mirror* mirror = nullptr, std::function<bool()> admission = {},
	            std::shared_ptr<linux_source::ProbePool> probe_pool = {},
	            std::unique_ptr<policy::ActivationPermit> permit = {});
	void collect(std::stop_token stop);
	void ship(std::stop_token stop);
	void publish_capabilities(std::stop_token stop);
	void drain(std::stop_token stop);
	struct SnapshotProgress {
		bool facts = false, outcomes = false;
		bool fact_loss = false, outcome_loss = false;
	};
	SnapshotProgress snapshot_barrier(std::stop_token stop, std::chrono::steady_clock::time_point deadline);
	uint64_t losses() const;
	uint64_t delivery_losses() const;
	causality::v1::CaptureTelemetry telemetry();
	void receive(std::stop_token stop);
	void receive_stalls(std::stop_token stop);
	void control(std::stop_token stop);
	void finish();
	void observe(model::Batch& batch);
	bool saturated() const;
	bool source_healthy() const;
	void delivery_limit(uint32_t events_per_second);
	linux_source::Usage linux_usage() const;
	uint64_t spool_bytes() const noexcept;

private:
	causality::Status emit(causality::v1::Event event) override;
	causality::Status flush(std::stop_token stop) override;
	void heartbeat();
	void persist();
	void advance_snapshot();
	void deliver_outcome(std::stop_token stop);
	bool deliver_facts(std::stop_token stop, delivery::Dispatch& dispatch);
	bool deliver_correction();
	void persist_outcome(const causality::v1::PlanOutcome& outcome);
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
	std::unique_ptr<delivery::Facts> transport_;
	delivery::Mirror* mirror_;
	std::unique_ptr<policy::ActivationPermit> permit_;
	std::function<bool()> admitted_;
	FactPipeline pipeline_;
	policy::ControlLoop controller_;
	policy::Capture capture_;
	policy::ProbeAccounting accounting_;
	std::atomic<bool> write_error_{false}, capture_allowed_{false}, policy_changed_{false};
	std::atomic<uint64_t> event_count_{0}, exported_bytes_{0};
	struct SnapshotBarrier {
		std::atomic<uint64_t> requested{0}, persisted{0};
		std::mutex mutex;
		std::condition_variable_any changed;
		uint64_t facts = 0, outcomes = 0;
		bool waiting = false;
		// Only the FIFO shipper owns the two outstanding prefixes and their generation.
		uint64_t shipping = 0;
		size_t pending_facts = 0, pending_outcomes = 0;
		bool awaiting_outcomes = false;
		bool completed = false;
	} barrier_;
	std::mutex telemetry_mutex_;
	causality::v1::CaptureTelemetry telemetry_;
	causality::v1::PlanAssignment feedback_;
	prometheus::Gauge& synced_;
	prometheus::Gauge& clock_error_;
	std::atomic<uint64_t> gaps_{0}, failed_writes_{0};
	prometheus::Family<prometheus::Histogram>& apply_latency_;
	prometheus::Counter& persisted_;
	prometheus::Counter& dropped_;
	prometheus::Counter& retries_;
	prometheus::Counter& sent_;
	prometheus::Counter& archived_;
	prometheus::Gauge& state_;
	prometheus::Gauge& bpf_known_;
	prometheus::Gauge& queue_limited_;
	std::unique_ptr<causality::IEventSink> sdk_gate_, linux_gate_;
	std::unique_ptr<SdkSocket> socket_, coverage_;
	std::unique_ptr<linux_source::Source> source_;
};

}  // namespace etrace::agent
