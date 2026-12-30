#include "report/result.h"

#include <algorithm>

#include "analysis/probe_plan.h"
#include "analysis/probe_shadow.h"
#include "causality/solver_policy.h"
#include "core/causality/facts.h"
#include "platform/digest.h"
#include "toolkit/replay_service.h"

namespace etrace::report {
namespace {
Json entry(bool present, uint64_t value) {
	return present ? Json(std::to_string(value)) : Json(nullptr);
}
}  // namespace

WitnessOutput::WitnessOutput(const causality::v1::WindowInput& window, const causality::v1::Diagnosis& d,
                             const causality::SolveBudget& budget)
    : used_(d.witness_bytes()),
      section_limit_(std::min<size_t>(budget.max_result_bytes / 8, 256 * 1024)),
      section_(section_limit_) {
	const auto& policy = window.solver_policy();
	auto limit = budget.witness_limit();
	if (policy.max_result_bytes())
		limit = std::min<uint64_t>(limit, policy.max_result_bytes() / 4);
	if (policy.has_max_witness_bytes())
		limit = std::min<uint64_t>(limit, policy.max_witness_bytes());
	remaining_ = limit - std::min(limit, used_);
}

bool WitnessOutput::append(Json& array, Json row) {
	const auto size = row.dump().size() + !array.empty();
	if (size > remaining())
		return false;
	remaining_ -= size;
	section_ -= size;
	used_ += size;
	array.push_back(std::move(row));
	return true;
}

Json project(const causality::v1::WindowInput& window, const causality::v1::Diagnosis& d, std::string_view encoded,
             bool impact, const causality::SolveBudget& budget) {
	auto raw = Json::parse(toolkit::proto_json(d));
	auto fingerprint = window;
	fingerprint.clear_revision();
	Json result = {
	        {"schema", "etrace.result/v1"},
	        {"kind", impact ? "impact" : "diagnosis"},
	        {"job_id", window.job_id()},
	        {"tenant", window.tenant()},
	        {"revision", std::to_string(window.revision())},
	        {"target", raw.value("target", Json(nullptr))},
	        {"status", d.status()},
	        {"provenance_verified", false},
	        {"source_trust", "unverified"},
	        {"metric_semantics_version", d.metric_semantics_version()},
	        {"algorithm", window.solver_policy().algorithm_version()},
	        {"rules", window.solver_policy().rule_version()},
	        {"input_digest", sha256_hex(fingerprint.SerializeAsString())},
	        {"window_digest", sha256_hex(encoded)},
	        {"policy_digest", window.manifest().policy_digest()},
	        {"capture_ref", d.capture_ref()},
	        {"observations", Json::array()},
	        {"claims", raw.at("claims")},
	        {"coverage", raw.value("coverage", Json(nullptr))},
	        {"clock_quality", d.clock_quality()},
	        {"truncated", d.truncated() || window.truncated()},
	        {"missing_evidence", raw.at("unknown_reasons")},
	        {"next_actions", Json::array()},
	        {"metrics",
	         {{"thread_blocked_ns", entry(d.has_thread_blocked_ns(), d.thread_blocked_ns())},
	          {"critical_path_delay_ns", entry(d.has_critical_path_delay_ns(), d.critical_path_delay_ns())},
	          {"peer_gpu_impact_ns", entry(d.has_peer_gpu_impact_ns(), d.peer_gpu_impact_ns())},
	          {"peer_partition_impact_ns", entry(d.has_peer_partition_impact_ns(), d.peer_partition_impact_ns())},
	          {"recoverable_idle_ns", nullptr}}}};
	if (d.has_peer_gpu_impact_upper_ns())
		result["metrics"]["peer_gpu_impact_upper_ns"] = std::to_string(d.peer_gpu_impact_upper_ns());
	if (d.has_peer_partition_impact_upper_ns())
		result["metrics"]["peer_partition_impact_upper_ns"] =
		        std::to_string(d.peer_partition_impact_upper_ns());
	for (const auto& gap : d.evidence_gaps())
		result["next_actions"].push_back(Json::parse(toolkit::proto_json(gap)));
	if (d.coverage().conflicting_ids()) {
		result["status"] = "PARTIAL";
		result["missing_evidence"].push_back("ambiguous_event_identity");
	}
	for (const auto& event : window.events()) {
		if (d.coverage().conflicting_ids())
			break;
		if (causality::key(event.id()) != causality::key(window.target()) || !causality::valid(event))
			continue;
		if (causality::comparable_workload(event)) {
			const auto& phase = event.workload_phase();
			result["workload"] = {{"comparison_key", causality::comparison_key(event)},
			                      {"model", phase.model_id()},
			                      {"model_version", phase.model_version()},
			                      {"engine_version", phase.engine_version()},
			                      {"phase", phase.phase()},
			                      {"parallel_group", phase.parallel_group()},
			                      {"parallel_mode", phase.parallel_mode()},
			                      {"world_size", phase.world_size()},
			                      {"measurement_scope", phase.measurement_scope()}};
		}
		if (!event.capture_ref().empty())
			result["capture_ref"] = event.capture_ref();
		auto* finish = causality::end(event);
		if (!finish)
			break;
		auto duration = causality::elapsed(event.stamp(), *finish);
		if (!causality::time_range(event.stamp()) || !causality::time_range(*finish)) {
			result["missing_evidence"].push_back("clock_uncertainty_unknown");
			result["status"] = "PARTIAL";
		}
		Json obs = {{"type", event.has_observation()
		                             ? causality::v1::ObservedInterval_Kind_Name(event.observation().kind())
		                     : event.has_wait() ? "WAIT"
		                                        : "INTERVAL"},
		            {"duration_ns", entry(duration.has_value(), duration.value_or(0))},
		            {"source_instance", event.id().source_instance()},
		            {"host_id", event.host_id()},
		            {"actor", event.actor().opaque_id()},
		            {"sequence", std::to_string(event.id().sequence())},
		            {"evidence_ref", event.observation().evidence_ref()},
		            {"start", Json::parse(toolkit::proto_json(event.stamp()))},
		            {"end", Json::parse(toolkit::proto_json(*finish))}};
		if (event.has_observation() && duration) {
			result["claims"].push_back({{"claim_id", sha256_hex(event.id().SerializeAsString())},
			                            {"subject", event.id().source_instance() + "#" +
			                                                std::to_string(event.id().sequence())},
			                            {"relation", obs.at("type")},
			                            {"grade", "OBSERVED"},
			                            {"evidence_refs", Json::array({result.at("target")})}});
		}
		result["observations"].push_back(std::move(obs));
		break;
	}
	if (!window.solver_policy().devices().empty() || !window.solver_policy().trusted_memberships().empty() ||
	    window.solver_policy().has_reference_baseline_ns()) {
		result["missing_evidence"].push_back("external_authority_required");
		if (d.status() == "COMPLETE")
			result["status"] = "PARTIAL";
	}
	WitnessOutput witnesses(window, d, budget);
	result["attribution"] = attribution(window, d, budget, witnesses);
	witnesses.next_section();
	explain(result, window, d, budget, witnesses);
	result["candidate_scans"] = entry(d.has_candidate_scans(), d.candidate_scans());
	result["witness_bytes"] = std::to_string(witnesses.used());
	if (result.at("next_actions").empty() && result.at("status") == "PARTIAL") {
		if (std::ranges::find(result.at("missing_evidence"), "clock_uncertainty_unknown") !=
		    result.at("missing_evidence").end())
			result["next_actions"].push_back("measure_clock_uncertainty");
		else if (!result.at("observations").empty())
			result["next_actions"].push_back("verify_wait_prerequisites");
	}
	if (auto plan = causality::shadow_probes(window, d, budget)) {
		Json actions = Json::array();
		for (const auto& a : plan->actions)
			actions.push_back({{"source", a.source},
			                   {"version", a.version},
			                   {"reason", a.reason},
			                   {"gap", a.gap},
			                   {"prerequisites", a.prerequisites},
			                   {"selected", a.selected},
			                   {"cold", a.cold},
			                   {"attempts", a.attempts},
			                   {"resolved", a.resolved},
			                   {"lower_bound", a.lower_bound ? Json(*a.lower_bound) : Json(nullptr)},
			                   {"score", a.score ? Json(*a.score) : Json(nullptr)},
			                   {"cost", Json::parse(toolkit::proto_json(a.cost))}});
		result["probe_shadow"] = {
		        {"status", plan->status},
		        {"executable", false},
		        {"planner_truncated", plan->planner_truncated},
		        {"utility", plan->utility},
		        {"estimated_events_per_second", plan->estimated_events_per_second},
		        {"incremental_cost", Json::parse(toolkit::proto_json(plan->incremental_cost))},
		        {"selected_sources", plan->selected_sources},
		        {"unresolved", plan->unresolved},
		        {"actions", std::move(actions)}};
	}
	result["diagnosis"] = std::move(raw);
	return result;
}
}  // namespace etrace::report
