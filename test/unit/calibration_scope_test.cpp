#include <gtest/gtest.h>

#include "query/calibration.h"

namespace etrace::query {
namespace {

namespace v1 = causality::v1;

v1::WindowInput serial_services() {
	v1::WindowInput input;
	input.set_tenant("tenant");
	input.set_job_id("job");
	input.set_end_ns(1000);
	input.set_revision(3);
	for (int i = 0; i < 2; ++i) {
		auto& event = *input.add_events();
		event.set_schema_version(1);
		event.set_job_id("job");
		event.set_host_id("host");
		event.set_provider("linux");
		event.mutable_id()->set_source_instance("svc");
		event.mutable_id()->set_sequence(i + 1);
		event.mutable_execution()->set_kind(v1::RESOURCE_SERVICE);
		event.mutable_execution()->set_predecessors_complete(true);
		for (auto* stamp : {event.mutable_stamp(), event.mutable_execution()->mutable_end()}) {
			const auto time = 50 * i + (stamp == event.mutable_stamp() ? 0 : 50);
			stamp->set_domain("monotonic");
			stamp->set_calibration_epoch(1);
			stamp->set_uncertainty_ns(0);
			stamp->set_raw_ns(time);
			stamp->set_normalized_ns(time);
		}
		auto& fence = *event.add_resources();
		fence.set_kind("execution_fence");
		fence.set_opaque_id("io");
		fence.set_generation(1);
		fence.set_scope("host");
		if (i) {
			auto* binding = event.add_dependencies();
			*binding->mutable_prerequisite() = input.events(0).id();
			*binding->mutable_resource() = fence;
			binding->set_relation(v1::EXECUTION_ORDER);
			*input.mutable_target() = event.id();
		}
	}
	return input;
}

TEST(CalibrationScope, LegacyCalibrationCannotValidateAnotherService) {
	const auto input = serial_services();
	const std::string id(64, 'a');
	const Calibration record{id, 3, 100, 90, "svc", 1, 10};
	auto check = calibrated_model(input, id, {record});
	ASSERT_TRUE(check.calibrated);
	v1::Intervention wrong;
	*wrong.mutable_event() = input.target();
	wrong.set_reduction_ns(10);
	EXPECT_FALSE(causality::simulate(input, {wrong}, check).has_benefit_ns());
}

TEST(CalibrationScope, VersionedJointScenarioIsOrderIndependentAndExact) {
	const auto input = serial_services();
	const std::string id(64, 'a');
	auto cal = config::parse<Calibration>("diagnosis_id: " + id + R"(
revision: 3
observed_baseline_ns: 100
observed_scenario_ns: 75
model_version: 1
interventions:
  - {source_instance: svc, sequence: 1, reduction_ns: 10}
  - {source_instance: svc, sequence: 2, reduction_ns: 15}
)");
	const auto key = cal.scenario_key();
	std::reverse(cal.interventions.begin(), cal.interventions.end());
	EXPECT_EQ(key, cal.scenario_key());
	auto request = cal.changes();
	auto check = calibrated_model(input, id, {cal}, request);
	ASSERT_TRUE(check.calibrated);
	auto out = causality::simulate(input, request, check);
	EXPECT_EQ(out.calibration_scope(), "diagnosis_revision_interventions_v1");
	EXPECT_EQ(out.benefit_ns(), 25u);
	request[0].set_reduction_ns(20);
	EXPECT_FALSE(calibrated_model(input, id, {cal}, request).calibrated);
	EXPECT_FALSE(causality::simulate(input, request, check).has_benefit_ns());
	request = cal.changes();
	request.pop_back();
	EXPECT_FALSE(calibrated_model(input, id, {cal}, request).calibrated);
	cal.model_version = 2;
	EXPECT_THROW(cal.validate(), Error);
	cal.model_version = 1;
	cal.interventions[0] = cal.interventions[1];
	EXPECT_THROW(cal.validate(), Error);
}

}  // namespace
}  // namespace etrace::query
