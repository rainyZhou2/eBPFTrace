#pragma once

#include <memory>
#include <semaphore>
#include <string>
#include "platform/ratelimit.h"

#include "collector/auth.h"
#include "collector/causality/admission.h"
#include "collector/causality/capture.h"
#include "collector/causality/plan_quota.h"
#include "collector/causality/quota_slot.h"
#include "collector/service.h"
#include "coordinator/grant_store.h"
#include "core/causality/ingest.h"
#include "etrace/v1/ingest.grpc.pb.h"
#include "platform/log.h"
#include "wire/wire.h"

namespace etrace::collector {

struct EvidenceGrant {
	std::string token;
	std::string job;
	std::string host;
	std::string provider;
};
void decode_fields(config::Fields& f, EvidenceGrant& grant);

struct HostRackMapping {
	std::string host;
	std::string rack;
};
void decode_fields(config::Fields& f, HostRackMapping& mapping);

struct StormGrantPolicy {
	bool enabled = false;
	std::string allocation_epoch = "epoch-1";
	std::string cluster_uid = "default";
	uint32_t global_limit = 80;
	uint32_t cluster_limit = 4;
	uint32_t rack_limit = 2;
	uint32_t tenant_in_cluster_limit = 2;
	uint32_t host_limit = 1;
	Duration max_ttl = 20s;
	Duration clock_skew_guard = 1s;
	std::vector<HostRackMapping> host_racks;
	void validate() const;
};
void decode_fields(config::Fields& f, StormGrantPolicy& policy);

struct FactPolicy {
	bool auto_diagnose = false;
	TriggerThresholds thresholds;
	uint32_t max_inflight = 32;
	uint32_t max_job_inflight = 0;
	uint32_t quota_slots = 0;
	FactQuota tenant_quota, job_quota;
	ratelimit::Policy job_rate{true, 100, 200};
	ratelimit::Policy tenant_rate{true, 500, 1000};
	std::vector<std::string> coverage_tokens;
	std::vector<EvidenceGrant> evidence_grants;
	uint32_t plan_host_limit = 16;
	bool plan_k8s_enabled = false;
	StormGrantPolicy storm_grants;
	void validate() const;
};
void decode_fields(config::Fields& f, FactPolicy& policy);

// GrpcHandler adapts IngestService.Push to an Ingester. The authenticator
// runs before the payload is decoded.
class GrpcHandler final : public etrace::v1::IngestService::Service {
public:
	GrpcHandler(Ingester& ing, Auth auth, wire::Limits limits, log::Logger log,
	            causality::FactWriter* facts = nullptr, std::string tenant = {}, FactPolicy policy = {},
	            telemetry::Registry* reg = nullptr, causality::LeaseHttpClient* leases = nullptr,
	            std::string ns = {});

	bool fact_ready() const;
	void maintain_quota(std::stop_token);
	grpc::Status Push(grpc::ServerContext* ctx, const etrace::v1::PushRequest* req,
	                  etrace::v1::PushResponse* resp) override;

	grpc::Status GetCapabilities(grpc::ServerContext*, const causality::v1::CapabilityRequest*,
	                             causality::v1::ContractCapabilities*) override;
	grpc::Status ReportPlanOutcome(grpc::ServerContext*, const causality::v1::PlanOutcome*,
	                               etrace::v1::PushResponse*) override;
	grpc::Status PollPlan(grpc::ServerContext* ctx, const causality::v1::PlanRequest* req,
	                      causality::v1::PlanAssignment* resp) override;
	grpc::Status PushFacts(grpc::ServerContext* ctx, const causality::v1::FactBatch* req,
	                       etrace::v1::PushResponse* resp) override;

private:
	bool authorized(const grpc::ServerContext& ctx) const;

	Ingester& ingester_;
	Auth auth_;
	wire::Limits limits_;
	log::Logger log_;
	causality::FactWriter* facts_;
	std::string tenant_;
	bool auto_diagnose_;
	TriggerThresholds thresholds_;
	std::counting_semaphore<1024> inflight_;
	std::optional<FactAdmission> admission_;
	std::optional<QuotaSlot> share_;
	ratelimit::Limiter jobs_, tenant_rate_, triggers_;
	auth::TokenSet coverage_;
	std::vector<EvidenceGrant> grants_;
	prometheus::Counter* throttled_;
	std::unique_ptr<coordinator::FencedGrantStore> storm_grants_;
	PlanQuota quota_;
	prometheus::Family<prometheus::Counter>* decisions_;
	prometheus::Family<prometheus::Histogram>* timings_;
};

}  // namespace etrace::collector
