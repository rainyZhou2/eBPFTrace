#include "analysis/validation/holdout.h"

#include <algorithm>
#include <cmath>
#include <limits>
#include <numeric>
#include <random>
#include <set>
#include <string_view>

namespace etrace::causality::validation {
namespace {
constexpr size_t kBootstrapSamples = 2000;
// Keep every paired sum exact in double, including a one-nanosecond unmonitored reference.
constexpr uint64_t kMaxDuration = (uint64_t{1} << std::numeric_limits<double>::digits) / kMaxRuns;

struct Sample {
	std::vector<int64_t> differences;
	int64_t control_sum_ns = 0, unmonitored_sum_ns = 0;

	void include(const PairedRun& run) {
		control_sum_ns += static_cast<int64_t>(run.control_ns);
		unmonitored_sum_ns += static_cast<int64_t>(run.unmonitored_ns);
		differences.push_back(static_cast<int64_t>(run.control_ns) - static_cast<int64_t>(run.scenario_ns));
	}
	double baseline() const { return static_cast<double>(control_sum_ns) / differences.size(); }
	double cost() const { return static_cast<double>(control_sum_ns - unmonitored_sum_ns) / differences.size(); }
	double delta() const {
		return std::accumulate(differences.begin(), differences.end(), 0.0) / differences.size();
	}
};

struct CostCell {
	size_t count = 0;
	int64_t sum = 0;

	void add(const PairedRun& run) {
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

bool invalid(const PairedRun& run) {
	return run.run_id.empty() || run.run_id.size() > 128 || run.time_block.empty() || run.time_block.size() > 128 ||
	       run.job_id.size() > 128 || run.discard_reason.size() > 128 || run.control_ns > kMaxDuration ||
	       run.scenario_ns > kMaxDuration || run.unmonitored_ns > kMaxDuration ||
	       (run.recoverable_idle_ns && *run.recoverable_idle_ns > kMaxDuration) ||
	       (!run.warmup && run.discard_reason.empty() && (!run.control_ns || !run.unmonitored_ns));
}

std::string release_evidence(const Experiment& experiment) {
	std::set<std::string_view> machines, families, parents, jobs;
	for (const auto* split : {&experiment.training, &experiment.holdout}) {
		bool control_first = false, scenario_first = false;
		const bool training = split == &experiment.training;
		for (const auto& run : *split) {
			if (!run.launch)
				return "missing_launch_proof";
			const auto& proof = *run.launch;
			if (!proof.rollback_verified || run.discard_reason == "rollback_failure")
				return "rollback_unverified";
			for (const auto* field : {&proof.machine_id, &proof.incident_family, &proof.parent_incident})
				if (field->empty() || field->size() > 128)
					return "missing_launch_identity";
			if (proof.pair_order != "AB" && proof.pair_order != "BA")
				return "invalid_pair_order";
			if (training) {
				machines.insert(proof.machine_id);
				families.insert(proof.incident_family);
				parents.insert(proof.parent_incident);
			} else if (machines.contains(proof.machine_id) || families.contains(proof.incident_family) ||
			           parents.contains(proof.parent_incident)) {
				return "holdout_scope_leakage";
			}
			if (run.warmup || !run.discard_reason.empty() || run.exposure != experiment.target)
				continue;
			if (!jobs.insert(run.job_id).second)
				return "duplicate_launch_job";
			control_first |= proof.pair_order == "AB";
			scenario_first |= proof.pair_order == "BA";
		}
		if (!control_first || !scenario_first)
			return "missing_counterbalanced_pairs";
	}
	return {};
}

std::string samples(const Experiment& v, Sample& training, Sample& holdout, RunCounts& train_counts,
                    RunCounts& test_counts, MonitoringCost& cost, double limit, uint64_t noise) {
	if (!std::isfinite(limit) || limit < 0 || limit > 0.10 || !v.resolution_ns ||
	    (v.minimum_release_pairs && (v.minimum_release_pairs < kMinRuns || v.minimum_release_pairs > kMaxRuns)) ||
	    noise > std::numeric_limits<int64_t>::max() || v.training.size() > kMaxRuns || v.holdout.size() > kMaxRuns)
		return "invalid_validation_experiment";
	cost.target = v.target;
	if ((!cost.target.first) != (!cost.target.second))
		return "monitoring_exposure_mismatch";
	std::set<std::string_view> ids, blocks, jobs;
	Costs train_costs, test_costs;
	for (const auto* split : {&v.training, &v.holdout}) {
		const bool fitting = split == &v.training;
		for (const auto& run : *split) {
			if (invalid(run))
				return "invalid_paired_run";
			if (run.job_id.empty())
				return "missing_run_job_id";
			if (!ids.insert(run.run_id).second ||
			    (!fitting && (jobs.contains(run.job_id) || blocks.contains(run.time_block))))
				return "non_independent_runs";
			if (fitting) {
				jobs.insert(run.job_id);
				blocks.insert(run.time_block);
			}
			auto& counts = fitting ? train_counts : test_counts;
			if (run.warmup) {
				++counts.warmup;
				continue;
			}
			if (!run.discard_reason.empty()) {
				++counts.discarded[run.discard_reason];
				continue;
			}
			const auto point = run.exposure;
			if ((!point.first) != (!point.second) || (point == Exposure{}) != (cost.target == Exposure{}))
				return "monitoring_exposure_mismatch";
			(fitting ? train_costs : test_costs)[point].add(run);
			// Auxiliary exposure points fit observation cost only, never the target effect.
			if (point == cost.target) {
				++counts.included;
				(fitting ? training : holdout).include(run);
			} else {
				++counts.auxiliary;
			}
		}
	}
	if (training.differences.size() < kMinRuns || holdout.differences.size() < kMinRuns)
		return "missing_independent_holdout";
	if (v.minimum_release_pairs) {
		if (training.differences.size() < v.minimum_release_pairs ||
		    holdout.differences.size() < v.minimum_release_pairs)
			return "insufficient_release_pairs";
		if (auto error = release_evidence(v); !error.empty())
			return error;
	}
	return cost.fit(train_costs, test_costs, limit, noise);
}

void confidence(const std::vector<int64_t>& differences, v1::SimulationValidation& stats) {
	const auto n = differences.size();
	std::mt19937_64 engine(0x455452414345);
	std::uniform_int_distribution<size_t> index(0, n - 1);
	std::vector<double> means(kBootstrapSamples);
	for (auto& mean : means) {
		int64_t sum = 0;
		for (size_t i = 0; i < n; ++i)
			sum += differences[index(engine)];
		mean = static_cast<double>(sum) / n;
	}
	std::ranges::sort(means);
	constexpr auto tail = kBootstrapSamples / 40;
	stats.set_ci95_lower_ns(std::floor(means[tail - 1]));
	stats.set_ci95_upper_ns(std::ceil(means[kBootstrapSamples - tail]));
}

std::optional<int64_t> idle_capacity(const Experiment& record, double limit, Exposure target, uint64_t noise) {
	if (!record.idle_model)
		return {};
	auto collect = [target](const std::vector<PairedRun>& runs) {
		Sample data;
		for (const auto& run : runs) {
			if (run.warmup || !run.discard_reason.empty() || run.exposure != target)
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
	confidence(test.differences, bounds);
	if (bounds.ci95_lower_ns() <= static_cast<int64_t>(noise))
		return {};
	return std::llround(fit.delta());
}

}  // namespace

Holdout::Holdout(const Experiment& experiment, double max_relative_error) : limit_(max_relative_error) {
	if (experiment.clock_error_ns > std::numeric_limits<int64_t>::max() / 2) {
		rejection_ = "invalid_validation_experiment";
		return;
	}
	noise_band_ns_ = std::max({experiment.resolution_ns, experiment.clock_error_ns * 2, experiment.noise_ns});
	Sample training, holdout;
	MonitoringCost cost;
	rejection_ = samples(experiment, training, holdout, training_, holdout_, cost, limit_, noise_band_ns_);
	if (!rejection_.empty())
		return;
	train_baseline_ = training.baseline();
	test_baseline_ = holdout.baseline();
	test_cost_ = holdout.cost();
	fitted_cost_ = cost.fitted;
	affine_ = cost.target != Exposure{};
	measured_ = holdout.delta();
	differences_ = std::move(holdout.differences);
	idle_ = idle_capacity(experiment, limit_, cost.target, noise_band_ns_);
}

std::optional<uint64_t> Holdout::baseline_ns() const {
	if (!rejection_.empty() || differences_.empty())
		return {};
	return static_cast<uint64_t>(std::llround(train_baseline_));
}

Assessment Holdout::evaluate(uint64_t predicted_baseline_ns, int64_t signed_delta_ns) const {
	Assessment result;
	auto reject = [&](const std::string& reason) {
		result.rejection = reason;
		return std::move(result);
	};
	if (!rejection_.empty())
		return reject(rejection_);
	if (differences_.empty())
		return reject("missing_independent_holdout");
	auto& stats = result.stats;
	stats.set_training_runs(training_.included);
	stats.set_holdout_runs(holdout_.included);
	stats.set_noise_band_ns(noise_band_ns_);
	auto error = [&](double actual) {
		return std::abs(static_cast<double>(predicted_baseline_ns) - actual) / actual;
	};
	stats.set_baseline_relative_error(std::max(error(train_baseline_), error(test_baseline_)));
	if (stats.baseline_relative_error() > limit_)
		return reject("baseline_error");
	const double intercept = train_baseline_ - predicted_baseline_ns - fitted_cost_;
	const double corrected = predicted_baseline_ns + intercept;
	stats.set_monitoring_cost_ns(fitted_cost_);
	stats.set_holdout_monitoring_cost_ns(test_cost_);
	stats.set_baseline_offset_ns(intercept);
	stats.set_corrected_baseline_ns(corrected);
	const auto reference = test_baseline_ - test_cost_;
	if (std::abs(test_cost_ - fitted_cost_) >
	    std::max(static_cast<double>(stats.noise_band_ns()), reference * limit_))
		return reject("monitoring_cost_drift");
	stats.set_baseline_relative_error(
	        std::max(stats.baseline_relative_error(), std::abs(corrected - reference) / reference));
	if (stats.baseline_relative_error() > limit_)
		return reject("baseline_error");
	result.assumption = affine_ ? "paired_affine_monitoring_cost_by_workload_and_resource"
	                            : "paired_additive_monitoring_cost_and_fixed_workload";
	confidence(differences_, stats);
	stats.set_measured_delta_ns(std::llround(measured_));
	if (std::abs(measured_) <= stats.noise_band_ns())
		return reject("indistinguishable_from_noise");
	if (stats.ci95_lower_ns() <= 0 && stats.ci95_upper_ns() >= 0)
		return reject("holdout_interval_crosses_zero");
	if ((signed_delta_ns > 0) != (measured_ > 0) || !signed_delta_ns)
		return reject("direction_mismatch");
	stats.set_delta_relative_error(std::abs((signed_delta_ns - measured_) / measured_));
	if (stats.delta_relative_error() > limit_)
		return reject("delta_error");
	if (signed_delta_ns > 0)
		result.recoverable_idle_ns = idle_;
	return result;
}
}  // namespace etrace::causality::validation
