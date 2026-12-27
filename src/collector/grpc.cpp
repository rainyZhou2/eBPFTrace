#include "collector/grpc.h"

#include <set>
#include <string_view>
#include <utility>

#include <algorithm>
#include <cmath>
#include "analysis/probe_plan.h"
#include "collector/causality/capture.h"
#include "collector/causality/legacy.h"
#include "core/causality/facts.h"
#include "platform/digest.h"
#include "platform/hex.h"
#include "storage/causality.h"
#include "wire/wire.h"

namespace etrace::collector {

void decode_fields(config::Fields& f, EvidenceGrant& g) {
	f("job", g.job)("host", g.host)("token", g.token)("provider", g.provider);
}

void decode_fields(config::Fields& f, FactPolicy& p) {
	f("max_inflight", p.max_inflight)("auto_diagnose", p.auto_diagnose)("job_rate", p.job_rate)(
	        "tenant_rate", p.tenant_rate)("coverage_tokens", p.coverage_tokens)(
	        "evidence_grants", p.evidence_grants)("plan_host_limit", p.plan_host_limit)("plan_k8s_enabled",
	                                                                                    p.plan_k8s_enabled);
}
void FactPolicy::validate() const {
	if (!plan_host_limit || plan_host_limit > 256)
		throw Error("invalid tenant plan budget");
	if (evidence_grants.size() > 256)
		throw Error("too many evidence grants");
	for (const auto& g : evidence_grants)
		if (g.job.empty() || g.job.size() > 256 || g.host.empty() || g.host.size() > 256 || g.token.empty() ||
		    (g.provider != "etrace-storage" && g.provider != "etrace-transport" &&
		     g.provider != "etrace-linux"))
			throw Error("invalid evidence grant");
	job_rate.validate();
	tenant_rate.validate();
	if (!max_inflight || max_inflight > 1024 || !std::isfinite(job_rate.rate) || !std::isfinite(tenant_rate.rate) ||
	    !std::isfinite(job_rate.burst) || !std::isfinite(tenant_rate.burst))
		throw Error("invalid fact throughput bounds");
}

GrpcHandler::GrpcHandler(Ingester& ing, Auth auth, wire::Limits limits, log::Logger log, causality::FactWriter* facts,
                         std::string tenant, FactPolicy policy, telemetry::Registry* reg,
                         causality::LeaseHttpClient* leases, std::string ns)
    : ingester_(ing),
      auth_(std::move(auth)),
      limits_(limits),
      log_(std::move(log)),
      facts_(facts),
      tenant_(std::move(tenant)),
      auto_diagnose_(policy.auto_diagnose),
      inflight_((policy.validate(), policy.max_inflight)),
      jobs_(policy.job_rate),
      tenant_rate_(policy.tenant_rate),
      triggers_({true, 1, 8}),
      coverage_(std::move(policy.coverage_tokens)),
      grants_(std::move(policy.evidence_grants)),
      throttled_(reg ? &reg->counter("etrace_collector_fact_throttled_total") : nullptr),
      quota_(policy.plan_host_limit, leases, std::move(ns)),
      decisions_(reg ? &reg->counter_family("etrace_plan_decisions_total", "Plan grants and admission rejections")
                     : nullptr) {
	if (policy.plan_k8s_enabled && !leases)
		throw Error("missing distributed budget coordinator");
}

bool GrpcHandler::authorized(const grpc::ServerContext& ctx) const {
	if (auth_.anonymous()) {
		return true;
	}
	auto range = ctx.client_metadata().equal_range("authorization");
	for (auto it = range.first; it != range.second; ++it) {
		if (auth_.authorize(std::string_view(it->second.data(), it->second.size()))) {
			return true;
		}
	}
	return false;
}

grpc::Status GrpcHandler::Push(grpc::ServerContext* ctx, const etrace::v1::PushRequest* req,
                               etrace::v1::PushResponse* resp) {
	if (!authorized(*ctx)) {
		return grpc::Status(grpc::StatusCode::UNAUTHENTICATED, "invalid token");
	}
	try {
		auto b = wire::from_proto(req->batch(), limits_);
		if (ctx->IsCancelled()) {
			return grpc::Status(grpc::StatusCode::CANCELLED, "context canceled");
		}
		resp->set_duplicate(ingester_.ingest(b));
		if (facts_) {
			write_legacy_observations(*facts_, tenant_, b);
		}
		return grpc::Status::OK;
	} catch (const wire::InvalidBatch& e) {
		return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, e.what());
	} catch (const InvalidBatch& e) {
		return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, e.what());
	} catch (const std::exception&) {
		return grpc::Status(grpc::StatusCode::UNAVAILABLE, "storage unavailable");
	} catch (...) {
		log_.error("grpc handler failed with a non-standard exception", {{"method", "Push"}});
		return grpc::Status(grpc::StatusCode::INTERNAL, "internal error");
	}
}

grpc::Status GrpcHandler::GetCapabilities(grpc::ServerContext* ctx, const causality::v1::CapabilityRequest*,
                                          causality::v1::ContractCapabilities* response) {
	if (!authorized(*ctx))
		return {grpc::StatusCode::UNAUTHENTICATED, "invalid token"};
	if (!facts_)
		return {grpc::StatusCode::UNIMPLEMENTED, "diagnostics disabled"};
	response->set_contract_revision(1);
	const auto* oneof = causality::v1::Event::descriptor()->FindOneofByName("payload");
	for (int i = 0; i < oneof->field_count(); ++i)
		response->add_payload_tags(oneof->field(i)->number());
	return grpc::Status::OK;
}

grpc::Status GrpcHandler::ReportPlanOutcome(grpc::ServerContext* ctx, const causality::v1::PlanOutcome* receipt,
                                            etrace::v1::PushResponse*) {
	if (!authorized(*ctx) || ctx->client_metadata().count("authorization") != 1)
		return {grpc::StatusCode::UNAUTHENTICATED, "missing agent credential"};
	auto* repo = dynamic_cast<causality::Repository*>(facts_);
	if (!repo)
		return {grpc::StatusCode::UNIMPLEMENTED, "diagnostics disabled"};
	const auto value = ctx->client_metadata().find("authorization")->second;
	auto token = auth::bearer_token({value.data(), value.size()});
	if (!token || !std::ranges::any_of(grants_, [&](const auto& g) {
		    return g.provider == "etrace-linux" && g.job == receipt->job_id() && g.host == receipt->host() &&
		           auth::constant_time_equal(*token, g.token);
	    }))
		return {grpc::StatusCode::PERMISSION_DENIED, "agent not authorized"};
	const auto& state = receipt->state();
	if (receipt->ByteSizeLong() > 4096 || !is_lower_hex(receipt->diagnosis_id(), 64) ||
	    !is_lower_hex(receipt->plan_id(), 64) || !receipt->revision() ||
	    receipt->policy_epoch() != receipt->revision() || receipt->observed_ns() <= 0 ||
	    receipt->reason().size() > 128 ||
	    (state != "ACCEPTED" && state != "APPLIED" && state != "EXPIRED" && state != "FAILED" &&
	     state != "REJECTED" && state != "REVOKED"))
		return {grpc::StatusCode::INVALID_ARGUMENT, "invalid outcome"};
	if (!jobs_.allow(receipt->job_id()) || !tenant_rate_.allow(tenant_))
		return {grpc::StatusCode::RESOURCE_EXHAUSTED, "outcome ingress budget"};
	try {
		auto report = repo->diagnosis(tenant_, receipt->diagnosis_id(), receipt->revision());
		if (!report || report->job_id() != receipt->job_id() ||
		    !std::ranges::any_of(report->probe_plans(), [&](auto& p) {
			    return p.host() == receipt->host() && p.provider() == "etrace-linux" &&
			           (state != "APPLIED" || std::ranges::equal(p.sources(), receipt->active_probes())) &&
			           causality::plan_identifier(receipt->diagnosis_id(), receipt->revision(), p) ==
			                   receipt->plan_id();
		    }))
			return {grpc::StatusCode::NOT_FOUND, "assignment not found"};
		const auto bytes = receipt->SerializeAsString();
		repo->save_artifact(tenant_, receipt->diagnosis_id(), receipt->revision(), 0,
		                    causality::ArtifactKind::plan_outcome, {sha256_hex(bytes), bytes});
		return grpc::Status::OK;
	} catch (const std::exception& e) {
		log_.warn("plan audit persistence failed", {{"err", e}});
		return {grpc::StatusCode::UNAVAILABLE, "audit persistence unavailable"};
	}
}

grpc::Status GrpcHandler::PollPlan(grpc::ServerContext* ctx, const causality::v1::PlanRequest* req,
                                   causality::v1::PlanAssignment* resp) {
	if (!authorized(*ctx))
		return {grpc::StatusCode::UNAUTHENTICATED, "invalid token"};
	auto* repository = dynamic_cast<causality::Repository*>(facts_);
	if (!repository)
		return {grpc::StatusCode::UNIMPLEMENTED, "diagnostics disabled"};
	if (req->job_id().empty() || req->job_id().size() > 128 || req->host_id().empty() ||
	    req->host_id().size() > 256)
		return {grpc::StatusCode::INVALID_ARGUMENT, "invalid probe scope"};
	std::set<std::string_view> hosts;
	bool authorized_host = false;
	std::optional<std::string> token;
	if (ctx->client_metadata().count("authorization") == 1) {
		auto raw = ctx->client_metadata().find("authorization")->second;
		token = auth::bearer_token({raw.data(), raw.size()});
	}
	for (const auto& grant : grants_) {
		if (grant.provider != "etrace-linux" || grant.job != req->job_id())
			continue;
		hosts.insert(grant.host);
		if (token && grant.host == req->host_id() && auth::constant_time_equal(*token, grant.token))
			authorized_host = true;
	}
	if (!authorized_host)
		return {grpc::StatusCode::PERMISSION_DENIED, "unassigned probe scope"};
	if (!tenant_rate_.allow(tenant_) || !jobs_.allow(req->job_id()))
		return {grpc::StatusCode::RESOURCE_EXHAUSTED, "plan poll budget"};
	try {
		*resp = repository->probe_plan(tenant_, *req);
		if (resp->has_plan() && !resp->plan().planner_version().empty()) {
			resp->set_policy_epoch(resp->revision());
			resp->set_plan_id(
			        causality::plan_identifier(resp->diagnosis_id(), resp->revision(), resp->plan()));
		}
		if (resp->has_plan()) {
			auto id = resp->plan_id().empty() ? causality::plan_identifier(resp->diagnosis_id(),
			                                                               resp->revision(), resp->plan())
			                                  : resp->plan_id();
			auto token_id = quota_.reserve(tenant_, req->job_id(), req->host_id(), id,
			                               static_cast<uint32_t>(hosts.size()), unix_nano(now()),
			                               resp->expires_ns());
			if (decisions_)
				decisions_
				        ->Add({{"decision", token_id ? "granted" : "rejected"},
				               {"reason", token_id ? "eligible" : "budget_or_conflict"},
				               {"planner_version",
				                resp->plan().planner_version().empty()
				                        ? "v1"
				                        : (resp->plan().planner_version() == "profile-v3" ? "v3"
				                                                                          : "v2")}})
				        .Increment();
			if (!token_id || repository->cancelled(tenant_, resp->diagnosis_id()))
				resp->Clear();
			else
				resp->set_fence(token_id);
		}
		return grpc::Status::OK;
	} catch (const std::exception& e) {
		log_.warn("probe plan read failed", {{"err", e}});
		return {grpc::StatusCode::UNAVAILABLE, "diagnosis storage unavailable"};
	}
}

grpc::Status GrpcHandler::PushFacts(grpc::ServerContext* ctx, const causality::v1::FactBatch* req,
                                    etrace::v1::PushResponse*) {
	if (!authorized(*ctx)) {
		return {grpc::StatusCode::UNAUTHENTICATED, "invalid token"};
	}
	if (!facts_) {
		return {grpc::StatusCode::UNIMPLEMENTED, "causality ingest is disabled"};
	}
	if (req->batch_id().empty() || req->batch_id().size() > 128 || req->events().empty() ||
	    static_cast<size_t>(req->events_size()) > causality::kFactBatchLimit ||
	    req->ByteSizeLong() > causality::kFactBatchBytes) {
		return {grpc::StatusCode::INVALID_ARGUMENT, "invalid fact batch limits"};
	}
	const auto& first = req->events(0);
	if (!causality::valid(first))
		return {grpc::StatusCode::INVALID_ARGUMENT, "invalid fact scope"};
	if (!tenant_rate_.allow(tenant_) || !jobs_.allow(first.job_id()) || !inflight_.try_acquire()) {
		if (throttled_)
			throttled_->Increment();
		return {grpc::StatusCode::RESOURCE_EXHAUSTED, "fact ingress budget"};
	}
	struct Slot {
		std::counting_semaphore<1024>& slots;
		~Slot() { slots.release(); }
	} slot{inflight_};
	bool trusted = false;
	std::optional<std::string> credential;
	if (ctx->client_metadata().count("authorization") == 1) {
		const auto& value = ctx->client_metadata().find("authorization")->second;
		credential = auth::bearer_token({value.data(), value.size()});
		trusted = credential && coverage_.contains(*credential);
	}
	for (const auto& event : req->events()) {
		if ((event.has_storage_io() || event.has_topology_binding() || event.has_transfer_segment()) &&
		    (!credential || !std::ranges::any_of(grants_, [&](const auto& g) {
			    return g.host == event.host_id() && g.job == event.job_id() &&
			           g.provider == event.provider() && auth::constant_time_equal(*credential, g.token);
		    })))
			return {grpc::StatusCode::INVALID_ARGUMENT, "untrusted infrastructure evidence"};
		if ((event.has_device_stall() || event.has_coverage_manifest()) &&
		    (!trusted || !causality::valid_device_evidence(event)))
			return {grpc::StatusCode::INVALID_ARGUMENT, "untrusted device coverage"};
		if (first.job_id() != event.job_id() || first.host_id() != event.host_id() ||
		    !causality::valid(event)) {
			return {grpc::StatusCode::INVALID_ARGUMENT, "invalid event"};
		}
	}
	if (ctx->IsCancelled()) {
		return {grpc::StatusCode::CANCELLED, "context canceled"};
	}
	try {
		facts_->write_facts(tenant_, *req);
		if (auto_diagnose_ && req->has_trigger() && !ctx->IsCancelled()) {
			auto* repo = dynamic_cast<causality::Repository*>(facts_);
			if (repo && triggers_.allow(first.job_id()) &&
			    submit_capture(*repo, tenant_, *req, unix_nano(now())))
				log_.info("capture submitted", {{"job", first.job_id()}, {"batch", req->batch_id()}});
			else
				log_.warn("capture declined", {{"job", first.job_id()}, {"batch", req->batch_id()}});
		}
		return grpc::Status::OK;
	} catch (const std::exception& e) {
		log_.warn("write causality facts failed", {{"err", e}});
		return {grpc::StatusCode::UNAVAILABLE, "storage unavailable"};
	}
}

}  // namespace etrace::collector
