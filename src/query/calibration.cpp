#include "query/calibration.h"

#include <algorithm>
#include <cmath>
#include <set>

#include <nlohmann/json.hpp>

#include "causality/replay.h"
#include "platform/hex.h"
#include "storage/causality.h"

namespace etrace::query {
namespace {

using Json = nlohmann::json;
namespace v1 = causality::v1;

bool bounded(std::string_view text) {
	return !text.empty() && text.size() <= 128;
}

bool valid_domain(const std::map<std::string, std::string>& domain) {
	for (auto key : {"device", "topology", "driver", "runtime", "algorithm", "parallelism", "input", "concurrency",
	                 "scheduler", "cache", "workload", "rank_layout", "batch"}) {
		if (!domain.contains(key))
			return false;
	}
	if (domain.contains("allocation_model") != domain.contains("billing_scope") ||
	    (domain.contains("allocation_model") && !is_lower_hex(domain.at("allocation_model"), 64)))
		return false;
	return domain.size() <= 32 && std::ranges::all_of(domain, [](const auto& pair) {
		       return bounded(pair.first) && bounded(pair.second);
	       });
}

Json runs(const std::vector<CalibrationRun>& values) {
	auto out = Json::array();
	for (const auto& value : values) {
		out.push_back({{"run_id", value.run_id},
		               {"time_block", value.time_block},
		               {"unmonitored_ns", value.unmonitored_ns},
		               {"control_ns", value.control_ns},
		               {"scenario_ns", value.scenario_ns},
		               {"warmup", value.warmup},
		               {"discard_reason", value.discard_reason}});
		// Omit absent extensions to preserve the artifact digest of previously stored records.
		if (!value.job_id.empty())
			out.back()["job_id"] = value.job_id;
		if (value.workload_units)
			out.back()["workload_units"] = value.workload_units;
		if (value.resource_units)
			out.back()["resource_units"] = value.resource_units;
		if (value.recoverable_idle_ns)
			out.back()["recoverable_idle_ns"] = *value.recoverable_idle_ns;
		if (value.launch) {
			const auto& proof = *value.launch;
			out.back()["launch"] = {{"machine_id", proof.machine_id},
			                        {"incident_family", proof.incident_family},
			                        {"parent_incident", proof.parent_incident},
			                        {"pair_order", proof.pair_order},
			                        {"rollback_verified", proof.rollback_verified}};
		}
	}
	return out;
}

}  // namespace

void decode_fields(config::Fields& f, SimulationPolicy& policy) {
	f("minimum_release_pairs", policy.minimum_release_pairs);
	f("publish_predictions", policy.publish_predictions)("require_independent_holdout",
	                                                     policy.require_independent_holdout)(
	        "max_relative_error", policy.max_relative_error)("domain", policy.domain)("active_digests",
	                                                                                  policy.active_digests);
}

void SimulationPolicy::validate() const {
	if (!require_independent_holdout || !std::isfinite(max_relative_error) || max_relative_error < 0 ||
	    max_relative_error > 0.10 || (publish_predictions && !valid_domain(domain)) ||
	    (minimum_release_pairs && (minimum_release_pairs < causality::validation::kMinRuns ||
	                               minimum_release_pairs > causality::validation::kMaxRuns)) ||
	    active_digests.size() > 256 ||
	    !std::ranges::all_of(active_digests, [](const auto& value) { return is_lower_hex(value, 64); }))
		throw Error("invalid simulation publication policy");
}

void decode_fields(config::Fields& f, CalibrationRun& run) {
	YAML::Node launch;
	f("launch", launch);
	if (!launch.IsNull()) {
		if (!launch.IsMap())
			config::fail(f.path(), "invalid launch proof");
		config::Fields fields(launch, f.path() + ".launch");
		auto& proof = run.launch.emplace();
		fields("machine_id", proof.machine_id)("incident_family", proof.incident_family)(
		        "parent_incident", proof.parent_incident)("pair_order", proof.pair_order)(
		        "rollback_verified", proof.rollback_verified);
		fields.done();
	}
	YAML::Node scenario, idle;
	f("recoverable_idle_ns", idle)("job_id", run.job_id)("workload_units", run.workload_units)("resource_units",
	                                                                                           run.resource_units);
	if (!idle.IsNull())
		config::decode(idle, run.recoverable_idle_ns.emplace(), f.path() + ".recoverable_idle_ns");
	f("run_id", run.run_id)("time_block", run.time_block)("unmonitored_ns", run.unmonitored_ns)(
	        "control_ns", run.control_ns)("scenario_ns", scenario)("warmup", run.warmup)("discard_reason",
	                                                                                     run.discard_reason);
	if (scenario.IsNull() && !run.warmup && run.discard_reason.empty())
		config::fail(f.path(), "paired run requires scenario_ns");
	config::decode(scenario, run.scenario_ns, f.path() + ".scenario_ns");
}

void decode_fields(config::Fields& f, CalibrationRecordV2& record) {
	f("plan_digest", record.plan_digest);
	YAML::Node clock, noise;
	f("tenant", record.tenant)("job_id", record.job_id)("target_source", record.target_source)(
	        "target_sequence", record.target_sequence)("snapshot_digest", record.snapshot_digest)(
	        "expanded_targets_digest", record.expanded_targets_digest)("rule_version", record.rule_version)(
	        "model", record.model)("domain", record.domain)("experiment_id", record.experiment_id)(
	        "approved_by", record.approved_by)("expires_at_ns", record.expires_at_ns)("revoked", record.revoked)(
	        "resolution_ns", record.resolution_ns)("clock_error_ns", clock)("noise_ns", noise)(
	        "training", record.training)("holdout", record.holdout);
	if (clock.IsNull() || noise.IsNull())
		config::fail(f.path(), "validation requires clock_error_ns and noise_ns");
	config::decode(clock, record.clock_error_ns, f.path() + ".clock_error_ns");
	config::decode(noise, record.noise_ns, f.path() + ".noise_ns");
}

void decode_fields(config::Fields& f, CalibrationStep& step) {
	YAML::Node low, high;
	f("source_instance", step.source_instance)("sequence", step.sequence)("reduction_ns", step.reduction_ns)(
	        "capacity", step.capacity)("match_operation", step.match_operation)(
	        "match_resource_kind", step.match_resource_kind)("match_resource_id", step.match_resource_id)(
	        "speedup_percent", step.speedup_percent)("minimum_reduction_ns", low)("maximum_reduction_ns", high);
	if (!low.IsNull())
		config::decode(low, step.minimum_reduction_ns.emplace(), f.path() + ".minimum_reduction_ns");
	if (!high.IsNull())
		config::decode(high, step.maximum_reduction_ns.emplace(), f.path() + ".maximum_reduction_ns");
}

void decode_fields(config::Fields& f, Calibration& c) {
	f("diagnosis_id", c.diagnosis_id)("revision", c.revision)("observed_baseline_ns", c.observed_baseline_ns)(
	        "observed_scenario_ns", c.observed_scenario_ns)("source_instance", c.source_instance)(
	        "sequence", c.sequence)("reduction_ns", c.reduction_ns)("interventions", c.interventions)(
	        "model_version", c.model_version)("validation", c.validation);
}

v1::Intervention CalibrationStep::change() const {
	v1::Intervention item;
	if (!source_instance.empty() || sequence) {
		item.mutable_event()->set_source_instance(source_instance);
		item.mutable_event()->set_sequence(sequence);
	}
	if (capacity)
		item.set_capacity(capacity);
	if (reduction_ns)
		item.set_reduction_ns(reduction_ns);
	if (minimum_reduction_ns)
		item.set_minimum_reduction_ns(*minimum_reduction_ns);
	if (maximum_reduction_ns)
		item.set_maximum_reduction_ns(*maximum_reduction_ns);
	if (speedup_percent)
		item.set_speedup_percent(speedup_percent);
	if (!match_operation.empty())
		item.set_match_operation(match_operation);
	if (!match_resource_kind.empty())
		item.set_match_resource_kind(match_resource_kind);
	if (!match_resource_id.empty())
		item.set_match_resource_id(match_resource_id);
	return item;
}

void CalibrationStep::validate() const {
	if (!causality::valid_intervention(change()))
		throw Error("invalid calibrated intervention");
}

void Calibration::validate() const {
	if (!is_lower_hex(diagnosis_id, 64) || !revision || interventions.size() > 128 ||
	    (model_version != 1 && model_version != 2))
		throw Error("invalid independent intervention calibration");
	if (model_version == 1) {
		if (!observed_baseline_ns || observed_scenario_ns > observed_baseline_ns)
			throw Error("invalid legacy measurement");
	} else {
		const auto& v = validation;
		if (observed_baseline_ns || observed_scenario_ns || !bounded(v.tenant) || !bounded(v.job_id) ||
		    (!v.plan_digest.empty() && !is_lower_hex(v.plan_digest, 64)) || v.target_source.empty() ||
		    v.target_source.size() > 256 || !v.target_sequence || !is_lower_hex(v.snapshot_digest, 64) ||
		    !is_lower_hex(v.expanded_targets_digest, 64) || !bounded(v.rule_version) || !bounded(v.model) ||
		    !valid_domain(v.domain) || !bounded(v.experiment_id) || !bounded(v.approved_by) ||
		    v.expires_at_ns <= 0 || !v.resolution_ns || v.resolution_ns > causality::kMaxWindowNs ||
		    v.clock_error_ns > causality::kMaxWindowNs || v.noise_ns > causality::kMaxWindowNs ||
		    v.training.size() > causality::validation::kMaxRuns ||
		    v.holdout.size() > causality::validation::kMaxRuns)
			throw Error("invalid validation binding or experiment");
		for (const auto* split : {&v.training, &v.holdout}) {
			for (const auto& run : *split) {
				if (run.launch &&
				    (!bounded(run.launch->machine_id) || !bounded(run.launch->incident_family) ||
				     !bounded(run.launch->parent_incident) ||
				     (run.launch->pair_order != "AB" && run.launch->pair_order != "BA")))
					throw Error("invalid launch proof");
				if (!bounded(run.run_id) || !bounded(run.time_block) || run.job_id.size() > 128 ||
				    (run.workload_units == 0) != (run.resource_units == 0) ||
				    run.discard_reason.size() > 128 || run.control_ns > causality::kMaxWindowNs ||
				    run.scenario_ns > causality::kMaxWindowNs ||
				    run.unmonitored_ns > causality::kMaxWindowNs ||
				    (run.recoverable_idle_ns && (*run.recoverable_idle_ns > causality::kMaxWindowNs ||
				                                 !v.domain.contains("idle_model") ||
				                                 !is_lower_hex(v.domain.at("idle_model"), 64) ||
				                                 v.domain.at("device") != "gpu")) ||
				    (!run.warmup && run.discard_reason.empty() &&
				     (!run.control_ns || !run.unmonitored_ns)))
					throw Error("invalid paired validation run");
			}
		}
		if (serialize().size() > 65536)
			throw Error("calibration exceeds artifact limit");
	}
	if (interventions.empty()) {
		CalibrationStep{source_instance, sequence, reduction_ns}.validate();
		return;
	}
	if (!source_instance.empty() || sequence || reduction_ns)
		throw Error("ambiguous intervention calibration");
	std::set<std::string> seen;
	std::set<std::pair<std::string_view, uint64_t>> events;
	for (const auto& step : interventions) {
		step.validate();
		if (!seen.insert(causality::scenario_key({step.change()})).second ||
		    (step.sequence && !events.emplace(step.source_instance, step.sequence).second))
			throw Error("duplicate calibrated event");
	}
}

std::vector<v1::Intervention> Calibration::changes() const {
	if (interventions.empty())
		return {CalibrationStep{source_instance, sequence, reduction_ns}.change()};
	std::vector<v1::Intervention> result;
	for (const auto& step : interventions)
		result.push_back(step.change());
	return result;
}

std::string Calibration::scenario_key() const {
	return causality::scenario_key(changes());
}

std::string Calibration::serialize() const {
	auto steps = Json::array();
	for (const auto& step : changes()) {
		Json data = {{"source_instance", step.event().source_instance()},
		             {"sequence", step.event().sequence()},
		             {"reduction_ns", step.reduction_ns()},
		             {"capacity", step.capacity()}};
		if (step.has_speedup_percent()) {
			data["match_operation"] = step.match_operation();
			data["match_resource_kind"] = step.match_resource_kind();
			data["match_resource_id"] = step.match_resource_id();
			data["speedup_percent"] = step.speedup_percent();
		}
		if (step.has_minimum_reduction_ns())
			data["minimum_reduction_ns"] = step.minimum_reduction_ns();
		if (step.has_maximum_reduction_ns())
			data["maximum_reduction_ns"] = step.maximum_reduction_ns();
		steps.push_back(std::move(data));
	}
	Json record = {{"diagnosis_id", diagnosis_id},
	               {"revision", revision},
	               {"model_version", model_version},
	               {"observed_baseline_ns", observed_baseline_ns},
	               {"observed_scenario_ns", observed_scenario_ns},
	               {"interventions", steps}};
	if (model_version == 2) {
		const auto& v = validation;
		record["validation"] = {{"tenant", v.tenant},
		                        {"job_id", v.job_id},
		                        {"target_source", v.target_source},
		                        {"target_sequence", v.target_sequence},
		                        {"snapshot_digest", v.snapshot_digest},
		                        {"expanded_targets_digest", v.expanded_targets_digest},
		                        {"rule_version", v.rule_version},
		                        {"model", v.model},
		                        {"domain", v.domain},
		                        {"experiment_id", v.experiment_id},
		                        {"approved_by", v.approved_by},
		                        {"expires_at_ns", v.expires_at_ns},
		                        {"revoked", v.revoked},
		                        {"resolution_ns", v.resolution_ns},
		                        {"clock_error_ns", v.clock_error_ns},
		                        {"noise_ns", v.noise_ns},
		                        {"training", runs(v.training)},
		                        {"holdout", runs(v.holdout)}};
		if (!v.plan_digest.empty())
			record["validation"]["plan_digest"] = v.plan_digest;
	}
	return record.dump();
}

causality::CalibrationCheck calibrated_model(const causality::v1::WindowInput& input, const std::string& id,
                                             const std::vector<Calibration>& records,
                                             const std::vector<causality::v1::Intervention>& changes,
                                             const causality::SolveBudget& budget) {
	const auto requested = causality::scenario_key(changes);
	for (const auto& cal : records) {
		if (cal.diagnosis_id != id || cal.revision != input.revision() || cal.model_version != 1 ||
		    (!changes.empty() && cal.scenario_key() != requested))
			continue;
		cal.validate();
		const auto training = cal.changes();
		const bool holdout = changes.empty() && training.size() == 1 && !training.front().has_capacity();
		causality::CalibrationCheck baseline{true, 0.10, cal.observed_baseline_ns};
		baseline.scope = causality::CalibrationScope{input.tenant(),
		                                             input.job_id(),
		                                             input.target().source_instance(),
		                                             input.target().sequence(),
		                                             input.revision(),
		                                             causality::scenario_key(training, holdout),
		                                             holdout};
		const auto validation = causality::simulate(input, training, baseline, budget);
		if (validation.has_benefit_ns() &&
		    causality::validate_baseline_calibration(
		            validation.benefit_ns(), {true, 0.10, cal.observed_baseline_ns - cal.observed_scenario_ns}))
			return baseline;
		return {};
	}
	return {};
}

}  // namespace etrace::query
