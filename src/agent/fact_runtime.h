#pragma once

#include <atomic>

#include "agent/exporter/grpc.h"
#include "agent/policy/control_loop.h"
#include "agent/source/fact_pipeline.h"
#include "agent/source/linux/source.h"
#include "agent/source/sdk_socket.h"
#include "platform/backoff.h"
#include "platform/spool.h"

namespace etrace::agent {

struct FactOptions {
	std::string job_id;
	std::string sdk_socket;
	bool linux_events = false;
	uint32_t target_pid = 0;
	uint32_t events_per_second = 5000;
	uint64_t clock_error_ns = 1000000;
	bool adaptive = false;
	std::vector<std::string> allowed_probes;
	std::vector<std::string> startup_probes;
	std::string kill_file;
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
	void control(std::stop_token stop);
	void finish();
	void observe(const model::Batch& batch);
	bool saturated() const;

private:
	causality::Status emit(causality::v1::Event event) override;
	causality::Status flush(std::stop_token stop) override;
	void heartbeat();
	void persist();
	void sample_clock();
	void report_loss(std::string reason, uint64_t count);

	FactOptions options_;
	std::string host_;
	std::string instance_;
	int64_t max_bytes_;
	backoff::Policy retry_;
	log::Logger log_;
	spool::Spool queue_;
	grpcexp::Exporter transport_;
	FactPipeline pipeline_;
	policy::ControlLoop controller_;
	std::atomic<uint64_t> gaps_{0};
	prometheus::Counter& dropped_;
	prometheus::Counter& retries_;
	prometheus::Counter& sent_;
	prometheus::Gauge& state_;
	std::unique_ptr<SdkSocket> socket_;
	std::unique_ptr<linux_source::Source> source_;
};

}  // namespace etrace::agent
