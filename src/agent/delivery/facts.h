#pragma once

#include <stop_token>

#include "causality/v1/service.pb.h"

namespace etrace::agent::delivery {
class RecoveryBudget;
class Dispatch;

enum class Destination { collector, history };

// Successful return commits the supplied batch id. PermanentError rejects it,
// all other errors keep the WAL record for a retry with the same id.
class Facts {
public:
	virtual ~Facts() = default;
	virtual RecoveryBudget* recovery_budget() const { return nullptr; }
	virtual int payload_limit() const = 0;
	virtual Destination destination() const = 0;
	virtual causality::v1::ContractCapabilities capabilities(std::stop_token stop) = 0;
	virtual void export_facts(std::stop_token stop, const causality::v1::FactBatch& batch) = 0;
	virtual causality::v1::PlanAssignment poll_plan(std::stop_token stop,
	                                                const causality::v1::PlanRequest& request) = 0;
	virtual void report_outcome(std::stop_token stop, const causality::v1::PlanOutcome& receipt) = 0;
};

}  // namespace etrace::agent::delivery
