#include "query/simulation.h"
#include "causality/replay.h"
#include "causality/replay_evidence.h"
#include "causality/solver_policy.h"

#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/io/zero_copy_stream_impl_lite.h>

#include <algorithm>
#include <charconv>
#include <cmath>
#include <numeric>
#include <random>
#include <set>

#include <nlohmann/json.hpp>

#include "core/causality/facts.h"
#include "platform/digest.h"

namespace etrace::query {
namespace {

using namespace causality;
using Json = nlohmann::json;

constexpr size_t kMinRuns = 5;
constexpr size_t kBootstrapSamples = 2000;
constexpr auto kRuleVersion = causality::kExecutionRules;

std::string simulation_slot(const std::string& id, const std::string& scenario) {
	return sha256_hex("simulation:v2:" + id + ":" + scenario);
}

void persist(Repository& repo, const std::string& tenant, const std::string& slot, uint64_t revision, ArtifactKind kind,
             const std::string& data) {
	const auto digest = sha256_hex(data);
	const auto rows = repo.artifacts(tenant, slot, revision, 0, kind, 32);
	if (std::ranges::any_of(rows, [&](const auto& row) { return row.digest == digest; }))
		return;
	if (rows.size() >= 32 || data.size() > 65536)
		throw Error("simulation artifact limit exceeded");
	repo.save_artifact(tenant, slot, revision, 0, kind, {digest, data});
}

std::string encode_prediction(v1::Simulation prediction) {
	auto& effects = *prediction.mutable_effects();
	std::sort(effects.begin(), effects.end(),
	          [](const auto& a, const auto& b) { return a.intervention_key() < b.intervention_key(); });
	std::string bytes;
	{
		google::protobuf::io::StringOutputStream output(&bytes);
		google::protobuf::io::CodedOutputStream wire(&output);
		wire.SetSerializationDeterministic(true);
		if (!prediction.SerializeToCodedStream(&wire) || wire.HadError())
			throw Error("simulation serialization failed");
	}
	return bytes;
}

struct Sample {
	std::vector<int64_t> differences;
	int64_t control_sum_ns = 0, unmonitored_sum_ns = 0;

	void include(const CalibrationRun& run) {
		if (!run.warmup && run.discard_reason.empty()) {
			control_sum_ns += static_cast<int64_t>(run.control_ns);
			unmonitored_sum_ns += static_cast<int64_t>(run.unmonitored_ns);
			differences.push_back(static_cast<int64_t>(run.control_ns) -
			                      static_cast<int64_t>(run.scenario_ns));
		}
	}
	double baseline() const { return static_cast<double>(control_sum_ns) / differences.size(); }
	double cost() const { return static_cast<double>(control_sum_ns - unmonitored_sum_ns) / differences.size(); }
	double delta() const {
		return std::accumulate(differences.begin(), differences.end(), 0.0) / differences.size();
	}
};

using Exposure = std::pair<uint32_t, uint32_t>;

Exposure exposure(const CalibrationRun& run) {
	return {run.workload_units, run.resource_units};
}

bool read_exposure(const CalibrationRecordV2& v, Exposure& target) {
	if (!v.domain.contains("workload_units") && !v.domain.contains("resource_units"))
		return true;
	auto read = [&](const char* key, uint32_t& count) {
		auto it = v.domain.find(key);
		if (it == v.domain.end())
			return false;
		const auto& text = it->second;
		const auto end = text.data() + text.size();
		auto [pos, ec] = std::from_chars(text.data(), end, count);
		return ec == std::errc{} && pos == end && count > 0;
	};
	return read("workload_units", target.first) && read("resource_units", target.second);
}

struct CostCell {
	size_t count = 0;
	int64_t sum = 0;

	void add(const CalibrationRun& run) {
		++count;
		sum += static_cast<int64_t>(run.control_ns) - static_cast<int64_t>(run.unmonitored_ns);
	}
	double mean() const { return static_cast<double>(sum) / count; }
};

using Costs = std::map<Exposure, CostCell>;

struct MonitoringCost {
	Exposure target{};
	double fitted = 0;

	std::string fit(const Costs& training, const Costs& holdout, double limit, double noise) {
		if (target == Exposure{}) {
			fitted = training.at(target).mean();
			return {};
		}
		if (training.size() != holdout.size())
			return "monitoring_exposure_mismatch";

		// Centering keeps the normal equations independent of large absolute workload counters.
		long double x = 0, y = 0, z = 0, n = 0;
		for (const auto& [point, cost] : training) {
			if (!holdout.contains(point))
				return "monitoring_exposure_mismatch";
			x += static_cast<long double>(point.first) * cost.count;
			y += static_cast<long double>(point.second) * cost.count;
			z += cost.sum;
			n += cost.count;
		}
		x /= n;
		y /= n;
		z /= n;
		long double xx = 0, xy = 0, yy = 0, xz = 0, yz = 0;
		for (const auto& [point, cost] : training) {
			const auto dx = point.first - x, dy = point.second - y;
			const auto dz = cost.sum - z * cost.count;
			xx += cost.count * dx * dx;
			xy += cost.count * dx * dy;
			yy += cost.count * dy * dy;
			xz += dx * dz;
			yz += dy * dz;
		}
		const auto det = xx * yy - xy * xy;
		if (det <= 1e-8L * xx * yy)
			return "unidentifiable_monitoring_cost";
		const auto workload = (xz * yy - yz * xy) / det;
		const auto resource = (yz * xx - xz * xy) / det;
		auto predict = [&](const Exposure& point) {
			return static_cast<double>(z + workload * (point.first - x) + resource * (point.second - y));
		};
		for (const auto* cells : {&training, &holdout}) {
			for (const auto& [point, cost] : *cells) {
				const auto estimate = predict(point);
				if (!std::isfinite(estimate) || estimate < -noise ||
				    std::abs(estimate - cost.mean()) > std::max(noise, std::abs(cost.mean()) * limit))
					return "monitoring_cost_drift";
			}
		}
		fitted = predict(target);
		return {};
	}
};

std::string samples(const CalibrationRecordV2& v, Sample& training, Sample& holdout, v1::SimulationValidation& stats,
                    MonitoringCost& cost, double limit) {
	if (!read_exposure(v, cost.target))
		return "monitoring_exposure_mismatch";
	std::set<std::string_view> ids, blocks, jobs;
	Costs train_costs, test_costs;
	for (const auto* split : {&v.training, &v.holdout}) {
		const bool fitting = split == &v.training;
		for (const auto& run : *split) {
			if (run.job_id.empty())
				return "missing_run_job_id";
			if (!ids.insert(run.run_id).second ||
			    (!fitting && (jobs.contains(run.job_id) || blocks.contains(run.time_block))))
				return "non_independent_runs";
			if (fitting) {
				jobs.insert(run.job_id);
				blocks.insert(run.time_block);
			}
			if (run.warmup || !run.discard_reason.empty())
				continue;
			const auto point = exposure(run);
			if ((point == Exposure{}) != (cost.target == Exposure{}))
				return "monitoring_exposure_mismatch";
			(fitting ? train_costs : test_costs)[point].add(run);
			// Auxiliary exposure points fit observation cost only, never the target effect.
			if (point == cost.target)
				(fitting ? training : holdout).include(run);
		}
	}
	stats.set_training_runs(training.differences.size());
	stats.set_holdout_runs(holdout.differences.size());
	stats.set_noise_band_ns(std::max({v.resolution_ns, v.clock_error_ns * 2, v.noise_ns}));
	if (training.differences.size() < kMinRuns || holdout.differences.size() < kMinRuns)
		return "missing_independent_holdout";
	return cost.fit(train_costs, test_costs, limit, stats.noise_band_ns());
}

void confidence(const Sample& sample, v1::SimulationValidation& stats) {
	const auto n = sample.differences.size();
	std::mt19937_64 engine(0x455452414345);
	std::uniform_int_distribution<size_t> index(0, n - 1);
	std::vector<double> means(kBootstrapSamples);
	for (auto& mean : means) {
		int64_t sum = 0;
		for (size_t i = 0; i < n; ++i)
			sum += sample.differences[index(engine)];
		mean = static_cast<double>(sum) / n;
	}
	std::ranges::sort(means);
	constexpr auto tail = kBootstrapSamples / 40;
	stats.set_ci95_lower_ns(std::floor(means[tail - 1]));
	stats.set_ci95_upper_ns(std::ceil(means[kBootstrapSamples - tail]));
}

std::optional<int64_t> idle_capacity(const CalibrationRecordV2& record, double limit, Exposure target) {
	if (!record.domain.contains("idle_model"))
		return {};
	auto collect = [target](const std::vector<CalibrationRun>& runs) {
		Sample data;
		for (const auto& run : runs) {
			if (run.warmup || !run.discard_reason.empty() || exposure(run) != target)
				continue;
			if (!run.recoverable_idle_ns)
				return Sample{};
			data.differences.push_back(static_cast<int64_t>(*run.recoverable_idle_ns));
		}
		return data;
	};
	const auto fit = collect(record.training), test = collect(record.holdout);
	if (fit.differences.size() < kMinRuns || test.differences.size() < kMinRuns || test.delta() <= 0 ||
	    std::abs(fit.delta() - test.delta()) > test.delta() * limit)
		return {};
	v1::SimulationValidation bounds;
	confidence(test, bounds);
	if (bounds.ci95_lower_ns() <=
	    static_cast<int64_t>(std::max({record.resolution_ns, record.noise_ns, record.clock_error_ns * 2})))
		return {};
	return std::llround(fit.delta());
}

std::string evaluate(const Sample& training, const Sample& holdout, v1::Simulation& sim, double limit,
                     const MonitoringCost& cost) {
	auto& stats = *sim.mutable_validation();
	auto error = [&](double actual) {
		return std::abs(static_cast<double>(sim.predicted_baseline_ns()) - actual) / actual;
	};
	stats.set_baseline_relative_error(std::max(error(training.baseline()), error(holdout.baseline())));
	if (stats.baseline_relative_error() > limit)
		return "baseline_error";
	const double intercept = training.baseline() - sim.predicted_baseline_ns() - cost.fitted;
	const double corrected = sim.predicted_baseline_ns() + intercept;
	stats.set_monitoring_cost_ns(cost.fitted);
	stats.set_holdout_monitoring_cost_ns(holdout.cost());
	stats.set_baseline_offset_ns(intercept);
	stats.set_corrected_baseline_ns(corrected);
	const auto reference = holdout.baseline() - holdout.cost();
	if (std::abs(holdout.cost() - cost.fitted) >
	    std::max(static_cast<double>(stats.noise_band_ns()), reference * limit))
		return "monitoring_cost_drift";
	stats.set_baseline_relative_error(
	        std::max(stats.baseline_relative_error(), std::abs(corrected - reference) / reference));
	if (stats.baseline_relative_error() > limit)
		return "baseline_error";
	sim.add_assumptions(cost.target == Exposure{} ? "paired_additive_monitoring_cost_and_fixed_workload"
	                                              : "paired_affine_monitoring_cost_by_workload_and_resource");
	confidence(holdout, stats);
	const auto measured = holdout.delta();
	stats.set_measured_delta_ns(std::llround(measured));
	if (std::abs(measured) <= stats.noise_band_ns())
		return "indistinguishable_from_noise";
	if (stats.ci95_lower_ns() <= 0 && stats.ci95_upper_ns() >= 0)
		return "holdout_interval_crosses_zero";
	if ((sim.signed_delta_ns() > 0) != (measured > 0) || !sim.signed_delta_ns())
		return "direction_mismatch";
	stats.set_delta_relative_error(std::abs((sim.signed_delta_ns() - measured) / measured));
	if (stats.delta_relative_error() > limit)
		return "delta_error";
	return {};
}

}  // namespace

causality::v1::Simulation validated_simulation(const v1::WindowInput& input, const std::string& diagnosis_id,
                                               const std::vector<v1::Intervention>& changes, const Calibration* record,
                                               const SimulationPolicy& policy, int64_t now_ns,
                                               const causality::SolveBudget& budget) {
	v1::Simulation sim;
	sim.set_graph_revision(input.revision());
	sim.set_scenario_key(sha256_hex(causality::scenario_key(changes)));
	auto reject = [&](const std::string& reason) {
		sim.set_status(reason == "indistinguishable_from_noise" ? reason : "model_unvalidated");
		sim.add_rejection_reasons(reason);
		sim.clear_signed_delta_ns();
		sim.clear_gpu_busy_delta_ns();
		sim.clear_gpu_allocated_delta_ns();
		sim.clear_partition_allocated_delta_ns();
		sim.clear_recoverable_idle_ns();
		sim.clear_allocation_model_digest();
		sim.clear_benefit_ns();
		sim.clear_benefit_bounds();
		sim.clear_interaction_ns();
		sim.clear_effects();
		sim.clear_scenario_ns();
		return sim;
	};
	if (!record || record->model_version != 2)
		return reject("missing_independent_holdout");
	if (!policy.publish_predictions)
		return reject("publication_disabled");
	policy.validate();
	record->validate();
	const auto& v = record->validation;
	if (record->diagnosis_id != diagnosis_id || record->revision != input.revision() ||
	    record->scenario_key() != causality::scenario_key(changes) || v.tenant != input.tenant() ||
	    v.job_id != input.job_id() || v.target_source != input.target().source_instance() ||
	    v.target_sequence != input.target().sequence())
		return reject("scope_mismatch");
	if (v.revoked)
		return reject("calibration_revoked");
	if (v.expires_at_ns <= now_ns)
		return reject("calibration_expired");
	if (v.rule_version != kRuleVersion)
		return reject("rule_version_mismatch");
	if (v.domain != policy.domain)
		return reject("domain_mismatch");
	if (input.ByteSizeLong() > budget.max_input_bytes + 65536)
		return reject("snapshot_too_large");
	auto snapshot = input;
	snapshot.clear_revision();
	if (sha256_hex(snapshot.SerializeAsString()) != v.snapshot_digest)
		return reject("snapshot_mismatch");

	Sample training, holdout;
	v1::SimulationValidation stats;
	MonitoringCost cost;
	if (auto failure = samples(v, training, holdout, stats, cost, policy.max_relative_error); !failure.empty())
		return reject(failure);
	causality::CalibrationCheck check{true, policy.max_relative_error,
	                                  static_cast<uint64_t>(std::llround(training.baseline()))};
	check.scope = causality::CalibrationScope{
	        v.tenant, v.job_id, v.target_source, v.target_sequence, record->revision, record->scenario_key(),
	        false,    true};
	sim = causality::simulate(input, changes, check, budget);
	if (!sim.has_signed_delta_ns())
		return sim;
	if (sim.model() != v.model)
		return reject("model_mismatch");
	if (sim.expanded_targets_digest() != v.expanded_targets_digest)
		return reject("expanded_targets_mismatch");

	const auto data = record->serialize();
	const auto encoded = Json::parse(data).at("validation");
	stats.set_training_digest(sha256_hex(encoded.at("training").dump()));
	stats.set_holdout_digest(sha256_hex(encoded.at("holdout").dump()));
	stats.set_expires_at_ns(v.expires_at_ns);
	*sim.mutable_validation() = std::move(stats);
	sim.set_validation_ref(sha256_hex(data));
	sim.set_snapshot_digest(v.snapshot_digest);
	sim.set_rule_version(v.rule_version);
	sim.set_model_version(record->model_version);
	sim.set_model_digest(sha256_hex(Json::array({v.rule_version, v.model, record->model_version, v.domain,
	                                             v.snapshot_digest, sim.validation().training_digest()})
	                                        .dump()));
	sim.set_calibration_scope("diagnosis_revision_job_and_time_holdout_v2");
	sim.mutable_applicability()->insert(v.domain.begin(), v.domain.end());
	if (auto failure = evaluate(training, holdout, sim, policy.max_relative_error, cost); !failure.empty())
		return reject(failure);
	if (!sim.allocation_model_digest().empty()) {
		const auto model = v.domain.find("allocation_model");
		const auto billing = v.domain.find("billing_scope");
		const bool matched = model != v.domain.end() && model->second == sim.allocation_model_digest() &&
		                     billing != v.domain.end() && !billing->second.empty() &&
		                     std::ranges::all_of(input.events(), [&](const auto& event) {
			                     return !event.has_allocation() ||
			                            (event.allocation().billing_scope() == billing->second &&
			                             event.allocation().model_digest() == model->second);
		                     });
		if (!matched) {
			sim.clear_gpu_allocated_delta_ns();
			sim.clear_partition_allocated_delta_ns();
			sim.clear_allocation_model_digest();
			sim.add_assumptions("allocation_domain_unverified");
		}
	}
	if (auto idle = idle_capacity(v, policy.max_relative_error, cost.target); idle && sim.signed_delta_ns() > 0) {
		sim.set_recoverable_idle_ns(*idle);
		sim.add_assumptions("independently_calibrated_idle_gpu_ns");
	}
	if (budget.interrupted())
		return reject(budget.stop.stop_requested() ? "cancelled" : "deadline_exceeded");
	return sim;
}

SimulationService::SimulationService(Repository& repo, std::string tenant, std::vector<Calibration> calibrations,
                                     bool persist_calibrations, SimulationPolicy policy)
    : repo_(repo),
      tenant_(std::move(tenant)),
      calibrations_(std::move(calibrations)),
      persist_calibrations_(persist_calibrations),
      policy_(std::move(policy)) {}

std::optional<Calibration> SimulationService::calibration(const std::string& id, uint64_t revision,
                                                          const std::string& scenario) const {
	for (const auto& item : calibrations_) {
		if (item.diagnosis_id == id && item.revision == revision && sha256_hex(item.scenario_key()) == scenario)
			return item;
	}
	if (!persist_calibrations_ || policy_.active_digests.empty())
		return {};
	std::optional<Calibration> active;
	for (const auto& row :
	     repo_.artifacts(tenant_, simulation_slot(id, scenario), revision, 0, ArtifactKind::calibration, 32)) {
		if (std::ranges::find(policy_.active_digests, row.digest) == policy_.active_digests.end())
			continue;
		if (active)
			return {};
		config::decode(YAML::Load(row.data), active.emplace(), "calibration");
		if (active->diagnosis_id != id || active->revision != revision ||
		    sha256_hex(active->scenario_key()) != scenario || sha256_hex(active->serialize()) != row.digest)
			throw Error("calibration scope mismatch");
	}
	return active;
}

void SimulationService::validate_impact(const std::string& id, const std::string& job, const std::string& snapshot,
                                        v1::ImpactTarget& target, const SolveBudget& budget) const {
	if (!policy_.publish_predictions || budget.interrupted() || target.strongest_claim() != "L2" ||
	    !target.has_delay_ns() || !target.delay_ns().has_upper_ns() || target.control_refs_size() < 4 ||
	    target.witness_refs().empty() || !target.witness_refs(0).has_event())
		return;
	std::set<std::string> scenarios;
	auto include = [&](const Calibration& record) {
		const auto& v = record.validation;
		if (record.model_version == 2 && record.diagnosis_id == id && record.revision == 1 &&
		    v.tenant == tenant_ && v.job_id == job && v.target_source == target.target().source_instance() &&
		    v.target_sequence == target.target().sequence())
			scenarios.insert(sha256_hex(record.scenario_key()));
	};
	for (const auto& record : calibrations_)
		include(record);
	if (persist_calibrations_ && !policy_.active_digests.empty()) {
		for (const auto& row : repo_.active_calibrations(tenant_, 1, policy_.active_digests)) {
			if (budget.interrupted())
				return;
			Calibration record;
			config::decode(YAML::Load(row.data), record, "calibration");
			if (sha256_hex(record.serialize()) != row.digest)
				throw Error("calibration digest mismatch");
			include(record);
		}
	}
	if (scenarios.empty() || scenarios.size() > std::min<size_t>(budget.max_branches, 64))
		return;
	auto input = repo_.snapshot(tenant_, id, 1, budget.max_events, budget.max_input_bytes);
	if (!input || input->tenant() != tenant_ || input->job_id() != job || input->revision() != 1 ||
	    input->truncated() || input->target().ByteSizeLong() != 0)
		return;
	input->clear_revision();
	if (sha256_hex(input->SerializeAsString()) != snapshot)
		return;
	input->set_revision(1);
	*input->mutable_target() = target.target();
	std::set<EventKey> proven;
	auto remember = [&](const auto& refs) {
		for (const auto& ref : refs)
			if (ref.has_event())
				proven.insert(key(ref.event()));
	};
	remember(target.witness_refs());
	for (const auto& path : target.paths())
		if (path.has_delay_ns() && path.delay_ns().has_upper_ns() && path.control_refs_size() >= 4)
			remember(path.refs());
	std::set<ResourceKey> pools;
	for (const auto& e : input->events())
		if (proven.contains(key(e.id())) && detail::verified_pool_member(e))
			pools.insert(key(e.replay_resource().pool()));
	for (const auto& e : input->events())
		if (detail::verified_pool_member(e) && pools.contains(key(e.replay_resource().pool())))
			proven.insert(key(e.id()));
	auto supported = [&](const auto& changes) {
		if (changes.empty())
			return false;
		for (const auto& change : changes) {
			if (!valid_intervention(change) || budget.interrupted() ||
			    (change.has_event() && !proven.contains(key(change.event()))))
				return false;
			if (change.has_speedup_percent()) {
				bool matched = false;
				for (const auto& e : input->events()) {
					if (!matches_class(e, change))
						continue;
					if (!proven.contains(key(e.id())))
						return false;
					matched = true;
				}
				if (!matched)
					return false;
			}
		}
		return true;
	};
	auto restored = budget;
	if (!restore_solver_policy(*input, restored))
		return;
	std::optional<v1::Simulation> best;
	int64_t expires = 0;
	for (const auto& scenario : scenarios) {
		if (budget.interrupted())
			return;
		const auto record = calibration(id, 1, scenario);
		if (!record || record->validation.revoked || record->validation.expires_at_ns <= unix_nano(now()))
			continue;
		const auto changes = record->changes();
		if (!supported(changes))
			continue;
		auto sim = validated_simulation(*input, id, changes, &*record, policy_, unix_nano(now()), restored);
		const auto& stats = sim.validation();
		if (!sim.has_signed_delta_ns() || sim.signed_delta_ns() <= 0 || stats.ci95_lower_ns() <= 0 ||
		    stats.ci95_upper_ns() < stats.ci95_lower_ns() || sim.validation_ref().empty() ||
		    budget.interrupted())
			continue;
		if (persist_calibrations_)
			persist(repo_, tenant_, simulation_slot(id, scenario), 1, ArtifactKind::calibration,
			        record->serialize());
		if (!best || stats.ci95_lower_ns() > best->validation().ci95_lower_ns()) {
			best = std::move(sim);
			expires = record->validation.expires_at_ns;
		}
	}
	if (!best)
		return;
	const auto& sim = *best;
	const auto& v = sim.validation();
	auto current = repo_.diagnosis(tenant_, id);
	if (!current || current->graph_revision() != 1 || current->status() != "COMPLETE" ||
	    (current->snapshot_expires_at_ns() > 0 && current->snapshot_expires_at_ns() <= unix_nano(now())) ||
	    current->snapshot_ref() != snapshot ||
	    !std::ranges::any_of(
	            current->impact_summary().targets(),
	            [&](const auto& match) { return match.SerializeAsString() == target.SerializeAsString(); }) ||
	    expires <= unix_nano(now()) || budget.interrupted())
		return;
	target.set_strongest_claim("L3");
	target.set_validation_ref(sim.validation_ref());
	target.mutable_benefit_ns()->set_lower_ns(v.ci95_lower_ns());
	target.mutable_benefit_ns()->set_upper_ns(v.ci95_upper_ns());
	target.clear_missing_evidence();
}

v1::Simulation SimulationService::run(const std::string& id, const v1::Diagnosis& report,
                                      const std::vector<v1::Intervention>& changes, const SolveBudget& budget) const {
	const auto revision = report.graph_revision();
	const auto scenario = sha256_hex(scenario_key(changes));
	auto reject = [&](const std::string& reason) {
		v1::Simulation sim;
		sim.set_status("model_unvalidated");
		sim.set_graph_revision(revision);
		sim.set_scenario_key(scenario);
		sim.add_rejection_reasons(reason);
		return sim;
	};
	if (report.snapshot_expires_at_ns() > 0 && report.snapshot_expires_at_ns() <= unix_nano(now()))
		return reject("snapshot_expired");
	const auto record = calibration(id, revision, scenario);
	if (!record || record->model_version != 2)
		return reject("missing_independent_holdout");
	if (!policy_.publish_predictions)
		return reject("publication_disabled");
	if (report.truncated() || report.status() != "COMPLETE")
		return reject("incomplete_execution_model");
	auto current = [&] {
		const auto latest = repo_.diagnosis(tenant_, id);
		return latest && latest->graph_revision() == revision && latest->status() == "COMPLETE";
	};
	if (!current())
		return reject("revision_superseded");
	const auto input = repo_.snapshot(tenant_, id, revision, budget.max_events, budget.max_input_bytes);
	if (!input || input->tenant() != tenant_ || input->job_id() != report.job_id() ||
	    input->revision() != revision || key(input->target()) != key(report.target()))
		return reject("missing_snapshot");
	auto restored = budget;
	if (!restore_solver_policy(*input, restored))
		return reject("snapshot_policy_mismatch");
	auto sim = validated_simulation(*input, id, changes, &*record, policy_, unix_nano(now()), restored);
	if (!sim.has_signed_delta_ns())
		return sim;
	const auto slot = simulation_slot(id, scenario);
	if (persist_calibrations_)
		persist(repo_, tenant_, slot, revision, ArtifactKind::calibration, record->serialize());
	if (!current())
		return reject("revision_superseded");
	if (record->validation.expires_at_ns <= unix_nano(now()))
		return reject("calibration_expired");
	if (budget.interrupted())
		return reject(budget.stop.stop_requested() ? "cancelled" : "deadline_exceeded");
	persist(repo_, tenant_, slot, revision, ArtifactKind::simulation, encode_prediction(sim));
	return sim;
}

std::vector<HistoricalSimulation> SimulationService::history(const std::string& id, uint64_t revision,
                                                             const std::string& scenario) const {
	const auto artifacts =
	        repo_.artifacts(tenant_, simulation_slot(id, scenario), revision, 0, ArtifactKind::simulation, 32);
	if (artifacts.empty())
		return {};
	const auto current = calibration(id, revision, scenario);
	const auto latest = repo_.diagnosis(tenant_, id);
	const auto ref = current ? sha256_hex(current->serialize()) : "";
	std::vector<HistoricalSimulation> history;
	for (const auto& row : artifacts) {
		auto& [item, reason] = history.emplace_back();
		if (!item.ParseFromString(row.data) || item.graph_revision() != revision ||
		    item.scenario_key() != scenario || !item.has_signed_delta_ns() || item.validation_ref().empty())
			throw Error("invalid historical simulation");
		if (!current || current->model_version != 2)
			reason = "calibration_unavailable";
		else if (current->validation.revoked)
			reason = "calibration_revoked";
		else if (item.validation_ref() != ref)
			reason = "calibration_replaced";
		else if (current->validation.expires_at_ns <= unix_nano(now()))
			reason = "calibration_expired";
		else if (item.calibration_scope() != "diagnosis_revision_job_and_time_holdout_v2")
			reason = "legacy_holdout_scope";
		else if (item.rule_version() != kRuleVersion)
			reason = "rule_version_mismatch";
		else if (policy_.domain != current->validation.domain)
			reason = "domain_mismatch";
		else if (!policy_.publish_predictions)
			reason = "publication_disabled";
		else if (!latest || latest->graph_revision() != revision)
			reason = "revision_superseded";
		else if (latest->snapshot_expires_at_ns() > 0 && latest->snapshot_expires_at_ns() <= unix_nano(now()))
			reason = "snapshot_expired";
		else if (item.validation().baseline_relative_error() > policy_.max_relative_error ||
		         item.validation().delta_relative_error() > policy_.max_relative_error)
			reason = "error_threshold_changed";
	}
	return history;
}

}  // namespace etrace::query
