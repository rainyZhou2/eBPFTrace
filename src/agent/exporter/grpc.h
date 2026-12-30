#pragma once

#include <memory>

#include "agent/delivery/facts.h"
#include "agent/delivery/flow_control.h"
#include "agent/plugin.h"
#include "agent/policy/host_monitor.h"
#include "etrace/v1/ingest.grpc.pb.h"
#include "platform/grpc.h"

namespace etrace::agent::grpcexp {

struct Options : grpcx::ClientConfig {
	Duration timeout = 10s;
	std::shared_ptr<policy::Traffic> traffic;
	std::shared_ptr<delivery::RecoveryBudget> recovery;

	void validate() const;
};

void decode_fields(config::Fields& f, Options& o);

// Exporter pushes batches to the collectors over gRPC. Batches larger than
// max_send_msg_bytes are sent in parts. InvalidArgument and authentication
// failures are permanent; everything else is retried.
class Exporter : public agent::Exporter, public delivery::Facts {
public:
	explicit Exporter(Options o);
	delivery::RecoveryBudget* recovery_budget() const override { return opts_.recovery.get(); }
	int payload_limit() const override { return opts_.max_send_msg_bytes; }
	delivery::Destination destination() const override { return delivery::Destination::collector; }
	void export_batch(std::stop_token st, const model::Batch& b) override;
	causality::v1::PlanAssignment poll_plan(std::stop_token st, const causality::v1::PlanRequest& request) override;
	causality::v1::ContractCapabilities capabilities(std::stop_token st) override;
	void report_outcome(std::stop_token st, const causality::v1::PlanOutcome& outcome) override;
	void export_facts(std::stop_token st, const causality::v1::FactBatch& batch) override;

private:
	void push(std::stop_token st, const etrace::v1::PushRequest& req);
	void push(std::stop_token st, const auto& request, auto rpc);

	Options opts_;
	std::shared_ptr<grpc::Channel> channel_;
	std::unique_ptr<etrace::v1::IngestService::Stub> stub_;
};

}  // namespace etrace::agent::grpcexp
