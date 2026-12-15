#include "collector/grpc.h"

#include <string_view>
#include <utility>

#include <cmath>
#include "collector/causality/capture.h"
#include "collector/causality/legacy.h"
#include "core/causality/facts.h"
#include "storage/causality.h"
#include "wire/wire.h"

namespace etrace::collector {

void decode_fields(config::Fields& f, FactPolicy& p) {
	f("max_inflight", p.max_inflight)("auto_diagnose", p.auto_diagnose)("job_rate", p.job_rate)(
	        "tenant_rate", p.tenant_rate)("coverage_tokens", p.coverage_tokens);
}
void FactPolicy::validate() const {
	job_rate.validate();
	tenant_rate.validate();
	if (!max_inflight || max_inflight > 1024 || !std::isfinite(job_rate.rate) || !std::isfinite(tenant_rate.rate) ||
	    !std::isfinite(job_rate.burst) || !std::isfinite(tenant_rate.burst))
		throw Error("invalid fact throughput bounds");
}

GrpcHandler::GrpcHandler(Ingester& ing, Auth auth, wire::Limits limits, log::Logger log, causality::FactWriter* facts,
                         std::string tenant, FactPolicy policy, telemetry::Registry* reg)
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
      throttled_(reg ? &reg->counter("etrace_collector_fact_throttled_total") : nullptr) {}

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
	try {
		*resp = repository->probe_plan(tenant_, *req);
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
	if (!coverage_.empty() && ctx->client_metadata().count("authorization") == 1) {
		const auto& value = ctx->client_metadata().find("authorization")->second;
		auto token = auth::bearer_token({value.data(), value.size()});
		trusted = token && coverage_.contains(*token);
	}
	for (const auto& event : req->events()) {
		if (event.has_device_stall() && (!trusted || !causality::valid_device_evidence(event)))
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
