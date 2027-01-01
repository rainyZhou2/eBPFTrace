#include "collector/grpc.h"
#include "core/causality/evidence.h"
#include "model/offcpu_evidence.h"

#include <set>
#include <string_view>
#include <unordered_map>
#include <utility>

#include <algorithm>
#include <cmath>
#include "analysis/probe_plan.h"
#include "collector/causality/capture.h"
#include "collector/causality/legacy.h"
#include "core/causality/facts.h"
#include "platform/backoff.h"
#include "platform/digest.h"
#include "platform/hex.h"
#include "storage/causality.h"
#include "wire/wire.h"

namespace etrace::collector {
namespace {
namespace v1 = causality::v1;
const std::set<std::string_view> providers{"etrace-storage", "etrace-transport", "etrace-linux",
                                           "etrace-agent",   "etrace.offcpu",    "etrace-cupti",
                                           "etrace-nccl",    "etrace-pytorch",   "etrace-pytorch-fr",
                                           "etrace-rdma",    "etrace-workload",  "etrace-device-coverage"};

bool permitted_payload(const v1::Event& e) {
	const auto& provider = e.provider();
	if (provider == "etrace-linux")
		return !e.has_storage_io() && !e.has_transfer_segment() && !e.has_topology_binding() &&
		       !e.has_device_stall() && !e.has_coverage_manifest() && !e.has_collective() &&
		       !e.has_group_membership() && !e.has_workload_phase() && !e.has_batch_membership();
	if (!e.dependencies().empty())
		return false;
	if (e.has_gap())
		return true;
	if (provider == "etrace-agent")
		return e.has_capabilities() && e.capabilities().sources().empty();
	if (provider == "etrace.offcpu")
		return e.has_observation() && e.observation().kind() >= v1::ObservedInterval::OFF_CPU_BLOCKED &&
		       e.observation().kind() <= v1::ObservedInterval::GPU_HOST_WAIT;
	if (provider == "etrace-device-coverage")
		return causality::valid_device_evidence(e);
	if (provider == "etrace-storage")
		return e.has_storage_io() || e.has_topology_binding();
	if (provider == "etrace-transport")
		return e.has_transfer_segment();
	if (provider == "etrace-cupti")
		return e.has_activity() || e.has_wait() || e.has_synchronization() || e.has_lifecycle();
	if (provider == "etrace-rdma")
		return e.has_rdma();
	if (provider == "etrace-workload")
		return e.has_workload_phase() || e.has_batch_membership();
	return e.has_collective() || e.has_group_membership() || causality::valid_progress_service(e, e.host_id()) ||
	       !causality::latency_kind(e).empty();
}

bool granted(const std::vector<EvidenceGrant>& grants, const std::optional<std::string>& credential,
             const std::string& job, const std::string& host, std::string_view provider) {
	return credential && std::ranges::any_of(grants, [&](const auto& grant) {
		       return grant.job == job && grant.host == host && grant.provider == provider &&
		              auth::constant_time_equal(*credential, grant.token);
	       });
}

std::optional<std::string> bearer(const grpc::ServerContext& ctx) {
	if (ctx.client_metadata().count("authorization") != 1)
		return {};
	const auto& value = ctx.client_metadata().find("authorization")->second;
	return auth::bearer_token({value.data(), value.size()});
}
}  // namespace

void decode_fields(config::Fields& f, EvidenceGrant& g) {
	f("job", g.job)("host", g.host)("token", g.token)("provider", g.provider);
}

void decode_fields(config::Fields& f, HostRackMapping& m) {
	f("host", m.host)("rack", m.rack);
}

void decode_fields(config::Fields& f, StormGrantPolicy& p) {
	f("enabled", p.enabled)("allocation_epoch", p.allocation_epoch)("cluster_uid", p.cluster_uid)(
	        "global_limit", p.global_limit)("cluster_limit", p.cluster_limit)("rack_limit", p.rack_limit)(
	        "tenant_in_cluster_limit", p.tenant_in_cluster_limit)("host_limit", p.host_limit)("max_ttl", p.max_ttl)(
	        "clock_skew_guard", p.clock_skew_guard)("host_racks", p.host_racks);
}

void StormGrantPolicy::validate() const {
	if (!enabled)
		return;
	if (allocation_epoch.empty() || allocation_epoch.size() > 128 || cluster_uid.empty() ||
	    cluster_uid.size() > 128)
		throw Error("invalid storm grant identity");
	if (!global_limit || !cluster_limit || cluster_limit > global_limit || !rack_limit ||
	    rack_limit > cluster_limit || !tenant_in_cluster_limit || tenant_in_cluster_limit > cluster_limit ||
	    !host_limit || host_limit > rack_limit)
		throw Error("invalid hierarchical storm grant limits");
	if (max_ttl < 1s || max_ttl > 5min || clock_skew_guard < 0s || clock_skew_guard > 30s)
		throw Error("invalid storm grant ttl or clock skew guard");
	if (host_racks.size() > 10000)
		throw Error("too many storm grant host rack mappings");
	std::set<std::string_view> seen;
	for (const auto& entry : host_racks) {
		if (entry.host.empty() || entry.host.size() > 256 || entry.rack.empty() || entry.rack.size() > 256 ||
		    !seen.insert(entry.host).second)
			throw Error("invalid or duplicate storm grant host rack mapping");
	}
}

void decode_fields(config::Fields& f, FactPolicy& p) {
	auto& t = p.thresholds;
	f("trigger_wait_ns", t.wait_ns)("trigger_p99_ns", t.p99_ns)("trigger_step_ns", t.step_ns)(
	        "trigger_ttft_ns", t.ttft_ns)("trigger_tpot_ns", t.tpot_ns);
	f("quota_slots", p.quota_slots)("max_job_inflight", p.max_job_inflight)("tenant_quota", p.tenant_quota)(
	        "job_quota", p.job_quota);
	f("max_inflight", p.max_inflight)("auto_diagnose", p.auto_diagnose)("job_rate", p.job_rate)(
	        "tenant_rate", p.tenant_rate)("coverage_tokens", p.coverage_tokens)(
	        "evidence_grants", p.evidence_grants)("plan_host_limit", p.plan_host_limit)(
	        "plan_k8s_enabled", p.plan_k8s_enabled)("storm_grants", p.storm_grants);
}
void FactPolicy::validate() const {
	storm_grants.validate();
	if (!plan_host_limit || plan_host_limit > 256)
		throw Error("invalid tenant plan budget");
	if (std::max({thresholds.wait_ns, thresholds.p99_ns, thresholds.step_ns, thresholds.ttft_ns,
	              thresholds.tpot_ns}) > 60000000000ULL)
		throw Error("invalid trigger threshold");
	if (evidence_grants.size() > 4096)
		throw Error("too many evidence grants");
	for (const auto& g : evidence_grants)
		if (g.job.empty() || g.job.size() > 256 || g.host.empty() || g.host.size() > 256 || g.token.empty() ||
		    !providers.contains(g.provider))
			throw Error("invalid evidence grant");
	if (quota_slots && (!plan_k8s_enabled || (!tenant_quota.bytes_per_second && !tenant_quota.events_per_second)))
		throw Error("quota_slots requires a Kubernetes tenant budget and a tenant quota");
	local_quota(job_quota, quota_slots);
	local_quota(tenant_quota, quota_slots);
	if (max_job_inflight > max_inflight)
		throw Error("max_job_inflight exceeds max_inflight");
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
      thresholds_(policy.thresholds),
      inflight_((policy.validate(), policy.max_inflight)),
      jobs_(policy.job_rate),
      tenant_rate_(policy.tenant_rate),
      triggers_({true, 1, 8}),
      coverage_(std::move(policy.coverage_tokens)),
      grants_(std::move(policy.evidence_grants)),
      throttled_(reg ? &reg->counter("etrace_collector_fact_throttled_total") : nullptr),
      quota_(policy.plan_host_limit, leases, ns),
      decisions_(reg ? &reg->counter_family("etrace_plan_decisions_total", "Plan grants and admission rejections")
                     : nullptr),
      timings_(reg ? &reg->histogram_family("etrace_diagnosis_seconds") : nullptr) {
	if (policy.max_job_inflight || policy.tenant_quota.bytes_per_second || policy.tenant_quota.events_per_second ||
	    policy.job_quota.bytes_per_second || policy.job_quota.events_per_second)
		admission_.emplace(local_quota(policy.tenant_quota, policy.quota_slots),
		                   local_quota(policy.job_quota, policy.quota_slots), policy.max_job_inflight);
	if (policy.plan_k8s_enabled && !leases)
		throw Error("missing distributed budget coordinator");
	if (policy.quota_slots)
		share_.emplace(*leases, ns, tenant_, policy.quota_slots,
		               quota_scope(policy.tenant_quota, policy.job_quota));
	if (policy.storm_grants.enabled) {
		causality::HierarchicalLimits h_limits{
		        .global = policy.storm_grants.global_limit,
		        .cluster = policy.storm_grants.cluster_limit,
		        .rack = policy.storm_grants.rack_limit,
		        .tenant_in_cluster = policy.storm_grants.tenant_in_cluster_limit,
		        .host = policy.storm_grants.host_limit,
		};
		const int64_t ttl_ns =
		        std::chrono::duration_cast<std::chrono::nanoseconds>(policy.storm_grants.max_ttl).count();
		const int64_t guard_ns =
		        std::chrono::duration_cast<std::chrono::nanoseconds>(policy.storm_grants.clock_skew_guard)
		                .count();
		storm_grants_ = std::make_unique<coordinator::FencedGrantStore>(policy.storm_grants.allocation_epoch,
		                                                                h_limits, ttl_ns, guard_ns);
		std::unordered_map<std::string, std::string> rack_by_host;
		for (const auto& entry : policy.storm_grants.host_racks) {
			rack_by_host.emplace(entry.host, entry.rack);
		}
		quota_.attach_storm_grants(storm_grants_.get(), policy.storm_grants.cluster_uid,
		                           [racks = std::move(rack_by_host)](std::string_view host) {
			                           const auto it = racks.find(std::string(host));
			                           return it != racks.end() ? it->second : std::string("unknown_rack");
		                           });
	}
}

bool GrpcHandler::fact_ready() const {
	return !share_ || share_->valid(std::chrono::steady_clock::now());
}

void GrpcHandler::maintain_quota(std::stop_token stop) {
	if (!share_)
		return;
	const backoff::Policy delay{.initial = 250ms, .max = 5s};
	int attempt = 0;
	while (!stop.stop_requested()) {
		bool renewed = false;
		try {
			renewed = share_->refresh(std::chrono::steady_clock::now());
		} catch (const std::exception&) {
			log_.warn("fact quota refresh unavailable");
		}
		attempt = renewed ? 6 : std::min(6, attempt + 1);
		if (!delay.wait(stop, attempt))
			return;
	}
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
		const auto legacy = b.resource.labels.find("job_attempt");
		if (facts_ && legacy != b.resource.labels.end())
			b.evidence_job = legacy->second;
		if (facts_ && (!b.evidence_job.empty() || legacy != b.resource.labels.end())) {
			if (!granted(grants_, bearer(*ctx), b.evidence_job, b.resource.node, "etrace.offcpu"))
				return {grpc::StatusCode::INVALID_ARGUMENT, "untrusted legacy fact scope"};
			b.evidence_tenant = tenant_;
			if (legacy != b.resource.labels.end())
				for (size_t i = 0; i < b.events.size(); ++i)
					b.events[i].evidence_id = model::offcpu_evidence_id(b, b.evidence_job, i);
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
	    !is_lower_hex(receipt->plan_id(), 64) || !receipt->revision() || !receipt->fence() ||
	    receipt->fence() >= INT64_MAX || receipt->policy_epoch() != 2 * receipt->fence() ||
	    receipt->observed_ns() <= 0 || receipt->observed_ns() > unix_nano(now() + 5s) ||
	    receipt->observed_ns() < unix_nano(now() - 24h) || receipt->reason().size() > 128 ||
	    (state != "ACCEPTED" && state != "APPLIED" && state != "EXPIRED" && state != "FAILED" &&
	     state != "REJECTED" && state != "REVOKED"))
		return {grpc::StatusCode::INVALID_ARGUMENT, "invalid outcome"};
	if (!jobs_.allow(receipt->job_id()) || !tenant_rate_.allow(tenant_))
		return {grpc::StatusCode::RESOURCE_EXHAUSTED, "outcome ingress budget"};
	try {
		auto grant = grant_for(*repo, tenant_, receipt->diagnosis_id(), receipt->revision(), receipt->fence());
		if (!grant)
			return {grpc::StatusCode::UNAVAILABLE, "assignment audit not yet visible"};
		const auto terminal = state == "EXPIRED" || state == "REVOKED";
		const auto& plan = grant->plan();
		if (receipt->delivery_revision() > 2 ||
		    (receipt->delivery_revision() &&
		     (receipt->deliveries().empty() || (!terminal && state != "FAILED"))))
			return {grpc::StatusCode::INVALID_ARGUMENT, "invalid delivery revision"};
		if (!receipt->deliveries().empty()) {
			std::set<std::string> missing(plan.sources().begin(), plan.sources().end());
			uint64_t events = 0, bytes = 0, losses = 0;
			for (const auto& row : receipt->deliveries()) {
				if (receipt->delivery_revision()) {
					auto extra = row.incremental_cost();
					extra.clear_user_cpu_ppm();
					extra.clear_bpf_cpu_ppm();
					extra.clear_export_bytes_per_second();
					auto measured = row;
					if (measured.has_incremental_cost())
						measured.mutable_incremental_cost()->clear_export_bytes_per_second();
					causality::set_delivery_rate(measured, receipt->duration_ns());
					if (extra.ByteSizeLong() ||
					    measured.SerializeAsString() != row.SerializeAsString() ||
					    row.cost_scope() !=
					            causality::delivery_scope(row, receipt->shared_cost_measurement()))
						return {grpc::StatusCode::INVALID_ARGUMENT,
						        "inconsistent source cost scope"};
				}
				if (!missing.erase(row.source()) || events > UINT64_MAX - row.events() ||
				    bytes > UINT64_MAX - row.exported_bytes())
					return {grpc::StatusCode::INVALID_ARGUMENT, "invalid delivery source"};
				events += row.events();
				bytes += row.exported_bytes();
				losses += std::min(UINT64_MAX - losses, row.losses());
			}
			if (!receipt->stopped_ns() || !missing.empty() || events != receipt->event_count() ||
			    bytes != receipt->exported_bytes() || losses != receipt->losses())
				return {grpc::StatusCode::INVALID_ARGUMENT, "inconsistent probe totals"};
		}
		if (grant->plan_id() != receipt->plan_id() || plan.host() != receipt->host() ||
		    plan.provider() != "etrace-linux" ||
		    receipt->closed_gaps() > static_cast<uint32_t>(plan.covered_gaps_size()) ||
		    (state == "APPLIED" && !std::ranges::equal(plan.sources(), receipt->active_probes())) ||
		    ((state == "APPLIED" || terminal) &&
		     (receipt->started_ns() <= 0 || receipt->started_ns() > receipt->observed_ns() ||
		      receipt->started_ns() >= grant->expires_ns())) ||
		    (terminal && (receipt->stopped_ns() < receipt->started_ns() ||
		                  receipt->stopped_ns() > receipt->observed_ns())) ||
		    (state == "REVOKED" && receipt->revocation_epoch() != receipt->policy_epoch() + 1) ||
		    (state != "REVOKED" && receipt->revocation_epoch()) ||
		    (state != "APPLIED" && !receipt->active_probes().empty()) ||
		    plan.incremental_cost().SerializeAsString() != receipt->estimated_cost().SerializeAsString())
			return {grpc::StatusCode::INVALID_ARGUMENT, "invalid assignment receipt"};
		auto report = repo->diagnosis(tenant_, receipt->diagnosis_id(), receipt->revision());
		if (!report || report->job_id() != receipt->job_id())
			return {grpc::StatusCode::INVALID_ARGUMENT, "outcome scope mismatch"};
		auto history = repo->artifacts(tenant_, receipt->diagnosis_id(), receipt->revision(), 0,
		                               causality::ArtifactKind::plan_outcome, 256);
		bool accepted = false, applied = false, finished = false;
		const bool correction = receipt->delivery_revision() == 2;
		for (const auto& row : history) {
			v1::PlanOutcome previous;
			if (!previous.ParseFromString(row.data) || previous.plan_id() != receipt->plan_id())
				continue;
			if (row.data == receipt->SerializeAsString())
				return grpc::Status::OK;
			accepted |= previous.state() == "ACCEPTED";
			applied |= previous.state() == "APPLIED";
			if (previous.state() != "ACCEPTED" && previous.state() != "APPLIED") {
				finished = true;
				if (correction && !valid_delivery_correction(previous, *receipt))
					return {grpc::StatusCode::INVALID_ARGUMENT, "invalid delivery correction"};
			}
		}
		if (correction && !finished)
			return {grpc::StatusCode::UNAVAILABLE, "terminal outcome not yet visible"};
		if ((finished && !correction) || (state == "ACCEPTED" && accepted) || (state == "APPLIED" && applied) ||
		    (applied && (state == "FAILED" || state == "REJECTED")))
			return {grpc::StatusCode::INVALID_ARGUMENT, "invalid receipt transition"};
		if ((state == "APPLIED" && !accepted) || (terminal && !applied))
			return {grpc::StatusCode::UNAVAILABLE, "prior outcome not yet visible"};
		const auto bytes = receipt->SerializeAsString();
		repo->save_artifact(tenant_, receipt->diagnosis_id(), receipt->revision(), 0,
		                    causality::ArtifactKind::plan_outcome, {sha256_hex(bytes), bytes});
		if (!correction && state != "ACCEPTED" && state != "APPLIED") {
			(void)quota_.confirm_withdrawn(tenant_, receipt->job_id(), receipt->host(),
			                               receipt->observed_ns());
		}
		if (decisions_ && !correction)
			decisions_
			        ->Add({{"planner_version", plan.planner_version().empty() ? "v1"
			                                   : plan.has_incremental_cost()  ? "v3"
			                                                                  : "v2"},
			               {"decision", state},
			               {"reason", "agent_receipt"}})
			        .Increment();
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
	    req->host_id().size() > 256 ||
	    (!req->active_capture_ref().empty() && !is_lower_hex(req->active_capture_ref(), 64)) ||
	    (!req->feedback_profile().empty() && !is_lower_hex(req->feedback_profile(), 64)))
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
		const auto instant = unix_nano(now());
		std::vector<std::string> eligible;
		for (const auto& host : resp->priority_hosts())
			if (hosts.contains(host))
				eligible.push_back(host);
		resp->clear_priority_hosts();
		if (eligible.empty() && resp->has_plan())
			eligible.push_back(resp->plan().host());
		const auto count = static_cast<uint32_t>(hosts.size());
		int64_t start = 0;
		uint64_t fence = 0;
		const auto& plan = resp->plan();
		const auto version = plan.planner_version().empty()           ? "v1"
		                     : plan.planner_version() == "profile-v3" ? "v3"
		                                                              : "v2";
		if (resp->has_plan() &&
		    !(resp->closed_gaps() && resp->closed_gaps() >= static_cast<uint32_t>(plan.covered_gaps_size())) &&
		    plan.host() == req->host_id() && plan.provider() == "etrace-linux" &&
		    (plan.planner_version().empty() || !plan.comparison().empty()) &&
		    (req->control_version() == 2 || plan.planner_version().empty()) &&
		    !repository->cancelled(tenant_, resp->diagnosis_id())) {
			auto id = causality::plan_identifier(resp->diagnosis_id(), resp->revision(), plan);
			fence = quota_.reserve_plan(tenant_, req->job_id(), id, *resp, eligible, count, instant, start);
		}
		if (decisions_ && resp->has_plan())
			decisions_
			        ->Add({{"decision", fence ? "granted" : "rejected"},
			               {"reason", fence ? "eligible" : "budget_or_conflict"},
			               {"planner_version", version}})
			        .Increment();
		if (!fence || !start || repository->cancelled(tenant_, resp->diagnosis_id())) {
			auto epoch = req->active_capture_ref().empty()
			                     ? 0
			                     : quota_.revoke(tenant_, req->job_id(), req->host_id(),
			                                     req->active_capture_ref(), instant);
			auto feedback = std::move(*resp->mutable_feedback());
			auto profile = resp->feedback_profile();
			auto closed = resp->closed_gaps();
			resp->Clear();
			*resp->mutable_feedback() = std::move(feedback);
			resp->set_feedback_profile(std::move(profile));
			resp->set_closed_gaps(closed);
			resp->set_policy_epoch(epoch);
			resp->set_revoked(epoch != 0);
		} else {
			resp->set_fence(fence);
			resp->set_grant_start_ns(start);
			resp->set_policy_epoch(2 * fence);
			resp->set_plan_id(causality::plan_identifier(resp->diagnosis_id(), resp->revision(), plan,
			                                             resp->policy_epoch()));
			if (instant == start ||
			    !grant_for(*repository, tenant_, resp->diagnosis_id(), resp->revision(), fence)) {
				auto grant = *resp;
				grant.clear_feedback();
				grant.clear_feedback_profile();
				grant.clear_closed_gaps();
				auto bytes = grant.SerializeAsString();
				repository->save_artifact(
				        tenant_, resp->diagnosis_id(), resp->revision(), static_cast<int64_t>(fence),
				        causality::ArtifactKind::plan_outcome, {sha256_hex(bytes), bytes});
			}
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
	const auto bytes = req->ByteSizeLong();
	if (req->batch_id().empty() || req->batch_id().size() > 128 || req->events().empty() ||
	    static_cast<size_t>(req->events_size()) > causality::kFactBatchLimit ||
	    bytes > causality::kFactBatchBytes || req->trigger().ByteSizeLong() > 32768) {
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
	auto phase_start = std::chrono::steady_clock::now();
	const auto credential = bearer(*ctx);
	const auto trusted = credential && coverage_.contains(*credential);
	for (const auto& event : req->events()) {
		if (!granted(grants_, credential, event.job_id(), event.host_id(), event.provider()) ||
		    !permitted_payload(event))
			return {grpc::StatusCode::INVALID_ARGUMENT, "untrusted fact scope or payload"};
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
	if (!fact_ready()) {
		if (throttled_)
			throttled_->Increment();
		return {grpc::StatusCode::UNAVAILABLE, "tenant quota lease unavailable"};
	}
	auto permit = admission_ ? admission_->acquire(first.job_id(), bytes, req->events_size()) : std::nullopt;
	if (admission_ && !permit) {
		if (throttled_)
			throttled_->Increment();
		return {grpc::StatusCode::RESOURCE_EXHAUSTED, "fact job or tenant quota"};
	}
	const char* stage = "ingest";
	auto observe = [&](const char* status) {
		const auto at = std::chrono::steady_clock::now();
		if (timings_)
			timings_->Add({{"stage", stage}, {"status", status}},
			              std::vector<double>{.001, .005, .025, .1, .5, 1, 5, 10, 30, 60, 300})
			        .Observe(std::chrono::duration<double>(at - phase_start).count());
		phase_start = at;
	};
	observe("ok");
	stage = "write";
	try {
		facts_->write_facts(tenant_, *req);
		observe("ok");
		if (auto_diagnose_ && req->has_trigger() && !ctx->IsCancelled()) {
			stage = "capture";
			auto* repo = dynamic_cast<causality::Repository*>(facts_);
			if (repo && granted(grants_, credential, first.job_id(), first.host_id(), "etrace-linux") &&
			    triggers_.allow(first.job_id()) &&
			    submit_capture(*repo, tenant_, *req, unix_nano(now()), thresholds_)) {
				observe("ok");
				log_.info("capture submitted", {{"job", first.job_id()}, {"batch", req->batch_id()}});
			} else {
				observe("declined");
				log_.warn("capture declined", {{"job", first.job_id()}, {"batch", req->batch_id()}});
			}
		}
		return grpc::Status::OK;
	} catch (const std::exception& e) {
		observe("error");
		log_.warn("write causality facts failed", {{"err", e}});
		return {grpc::StatusCode::UNAVAILABLE, "storage unavailable"};
	}
}

}  // namespace etrace::collector
