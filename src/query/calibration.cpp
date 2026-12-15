#include "query/calibration.h"

#include <set>

#include "platform/hex.h"

namespace etrace::query {

void decode_fields(config::Fields& f, CalibrationStep& step) {
	f("source_instance", step.source_instance)("sequence", step.sequence)("reduction_ns", step.reduction_ns)(
	        "capacity", step.capacity);
}

void decode_fields(config::Fields& f, Calibration& c) {
	f("diagnosis_id", c.diagnosis_id)("revision", c.revision)("observed_baseline_ns", c.observed_baseline_ns)(
	        "observed_scenario_ns", c.observed_scenario_ns)("source_instance", c.source_instance)(
	        "sequence", c.sequence)("reduction_ns", c.reduction_ns)("interventions", c.interventions)(
	        "model_version", c.model_version);
}

void CalibrationStep::validate() const {
	if (source_instance.empty() || source_instance.size() > 256 || !sequence || (!reduction_ns == !capacity))
		throw Error("invalid calibrated intervention");
}

void Calibration::validate() const {
	if (!is_lower_hex(diagnosis_id, 64) || !revision || !observed_baseline_ns ||
	    observed_scenario_ns > observed_baseline_ns || interventions.size() > 128 || model_version != 1)
		throw Error("invalid independent intervention calibration");
	if (interventions.empty()) {
		CalibrationStep{source_instance, sequence, reduction_ns}.validate();
		return;
	}
	if (!source_instance.empty() || sequence || reduction_ns)
		throw Error("ambiguous intervention calibration");
	std::set<std::pair<std::string_view, uint64_t>> seen;
	for (const auto& step : interventions) {
		step.validate();
		if (!seen.emplace(step.source_instance, step.sequence).second)
			throw Error("duplicate calibrated event");
	}
}

std::vector<causality::v1::Intervention> Calibration::changes() const {
	std::vector<causality::v1::Intervention> result;
	auto append = [&](const CalibrationStep& step) {
		auto& intervention = result.emplace_back();
		intervention.mutable_event()->set_source_instance(step.source_instance);
		intervention.mutable_event()->set_sequence(step.sequence);
		if (step.capacity)
			intervention.set_capacity(step.capacity);
		else
			intervention.set_reduction_ns(step.reduction_ns);
	};
	if (interventions.empty())
		append({source_instance, sequence, reduction_ns});
	else
		for (const auto& step : interventions)
			append(step);
	return result;
}

std::string Calibration::scenario_key() const {
	return causality::scenario_key(changes());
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
