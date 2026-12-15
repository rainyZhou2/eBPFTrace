#include "query/calibration.h"

#include "platform/hex.h"

namespace etrace::query {

void decode_fields(config::Fields& f, Calibration& c) {
	f("diagnosis_id", c.diagnosis_id)("revision", c.revision)("observed_baseline_ns", c.observed_baseline_ns)(
	        "observed_scenario_ns", c.observed_scenario_ns)("source_instance", c.source_instance)(
	        "sequence", c.sequence)("reduction_ns", c.reduction_ns);
}

void Calibration::validate() const {
	if (!is_lower_hex(diagnosis_id, 64) || !revision || !observed_scenario_ns ||
	    observed_scenario_ns >= observed_baseline_ns || source_instance.empty() || source_instance.size() > 256 ||
	    !sequence || !reduction_ns)
		throw Error("invalid independent intervention calibration");
}

causality::CalibrationCheck calibrated_model(const causality::v1::WindowInput& input, const std::string& id,
                                             const std::vector<Calibration>& records) {
	for (const auto& cal : records) {
		if (cal.diagnosis_id != id || cal.revision != input.revision())
			continue;
		causality::v1::Intervention change;
		change.mutable_event()->set_source_instance(cal.source_instance);
		change.mutable_event()->set_sequence(cal.sequence);
		change.set_reduction_ns(cal.reduction_ns);
		causality::CalibrationCheck baseline{true, 0.10, cal.observed_baseline_ns};
		auto validation = causality::simulate(input, {change}, baseline);
		if (validation.has_benefit_ns() &&
		    causality::validate_baseline_calibration(
		            validation.benefit_ns(), {true, 0.10, cal.observed_baseline_ns - cal.observed_scenario_ns}))
			return baseline;
	}
	return {};
}

}  // namespace etrace::query
