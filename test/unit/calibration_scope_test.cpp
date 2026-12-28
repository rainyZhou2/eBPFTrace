#include <gtest/gtest.h>

#include "analysis/critical_path.h"
#include "causality/incremental.h"
#include "query/calibration.h"
#include "simulation_fixture.h"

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

TEST(CalibrationScope, BoundsAndSelectorsCannotBorrowAnExactCalibration) {
	const auto input = serial_services();
	const std::string id(64, 'a');
	const Calibration record{id, 3, 100, 90, "svc", 1, 10};
	auto request = record.changes();
	const auto check = calibrated_model(input, id, {record}, request);
	ASSERT_TRUE(check.calibrated);
	request.front().set_maximum_reduction_ns(30);
	EXPECT_NE(causality::scenario_key(request), record.scenario_key());
	EXPECT_FALSE(causality::simulate(input, request, check).has_benefit_ns());
	request = record.changes();
	request.front().set_match_operation("RESOURCE_SERVICE");
	EXPECT_EQ(causality::simulate(input, request, true).status(), "invalid_intervention");
	v1::Intervention category;
	category.set_match_operation("RESOURCE_SERVICE");
	category.set_speedup_percent(50);
	category.set_match_resource_id("not-a-pool");
	EXPECT_EQ(causality::simulate(input, {category}, true).status(), "invalid_intervention");
}

TEST(CalibrationScope, RejectsImplicitPoolMembersAndUnvalidatedForecasts) {
	auto input = serial_services();
	auto& e = *input.mutable_events(0);
	auto* spec = e.mutable_replay_resource();
	*spec->mutable_pool() = e.resources(0);
	spec->set_capacity(1);
	spec->set_discipline(v1::ReplayResource::FIFO_PRIORITY);
	v1::Intervention change;
	*change.mutable_event() = e.id();
	change.set_capacity(2);
	EXPECT_EQ(causality::simulate(input, {change}, true).status(), "incomplete_resource_pool");
	EXPECT_FALSE(causality::simulate(input, {change}, false).has_benefit_ns());
}

v1::WindowInput parallel_services() {
	auto input = serial_services();
	input.set_end_ns(100000000);
	*input.add_events() = input.events(1);
	auto& target = *input.mutable_events(2);
	target.mutable_id()->set_sequence(3);
	*input.mutable_target() = target.id();
	input.mutable_events(1)->clear_dependencies();
	*target.add_dependencies() = target.dependencies(0);
	*target.mutable_dependencies(1)->mutable_prerequisite() = input.events(1).id();
	auto time = [](v1::ClockStamp* stamp, int value) {
		stamp->set_normalized_ns(value * 1000000);
		stamp->set_raw_ns(value * 1000000);
	};
	time(input.mutable_events(0)->mutable_execution()->mutable_end(), 60);
	time(input.mutable_events(1)->mutable_stamp(), 0);
	time(input.mutable_events(1)->mutable_execution()->mutable_end(), 45);
	time(target.mutable_stamp(), 60);
	time(target.mutable_execution()->mutable_end(), 80);
	return input;
}

TEST(CalibrationScope, V01ParallelServicesAndV02Interaction) {
	const auto input = parallel_services();
	v1::Intervention first, second;
	*first.mutable_event() = input.events(0).id();
	*second.mutable_event() = input.events(1).id();
	first.set_reduction_ns(30000000);
	second.set_reduction_ns(10000000);
	auto result = causality::simulate(input, {first}, true);
	ASSERT_EQ(result.predicted_baseline_ns(), 80000000u) << result.DebugString();
	EXPECT_EQ(result.scenario_ns(), 65000000u);
	EXPECT_EQ(result.benefit_ns(), 15000000u);
	EXPECT_FALSE(causality::simulate(input, {first}, false).has_benefit_ns());
	auto record = testing::approved(input, {"svc", 1, 30000000}, 81000000, 66000000);
	const auto published =
	        validated_simulation(input, record.diagnosis_id, {first}, &record, testing::publication(), 1);
	EXPECT_EQ(published.signed_delta_ns(), 15000000) << published.DebugString();
	EXPECT_NEAR(published.validation().baseline_relative_error(), 1.0 / 81, 1e-9);
	EXPECT_DOUBLE_EQ(published.validation().delta_relative_error(), 0);
	result = causality::simulate(input, {first, second}, true);
	ASSERT_EQ(result.effects_size(), 2);
	EXPECT_EQ(result.effects(0).standalone_benefit_ns(), 15000000u);
	EXPECT_EQ(result.effects(1).marginal_benefit_ns(), 10000000u);
	EXPECT_EQ(result.benefit_ns(), 25000000u);
	EXPECT_NE(result.GetDescriptor()->FindFieldByName("interaction_ns"), nullptr);
	EXPECT_EQ(result.interaction_ns(), 10000000);
	EXPECT_EQ(result.signed_delta_ns(), 25000000);
	EXPECT_EQ(result.effects(0).marginal_delta_ns(), 25000000);
	EXPECT_EQ(result.effects(1).standalone_delta_ns(), 0);
}

TEST(CalibrationScope, V03CapacityRegressionRetainsSignedEffectsWithoutUnsignedBenefit) {
	auto input = parallel_services();
	for (int i = 0; i < 2; ++i) {
		auto& e = *input.mutable_events(i);
		auto& pool = *e.add_resources();
		pool.set_kind("replay_pool");
		pool.set_scope("host");
		pool.set_opaque_id("scheduler");
		pool.set_generation(1);
		*e.mutable_replay_resource()->mutable_pool() = pool;
		e.mutable_replay_resource()->set_capacity(2);
		e.mutable_replay_resource()->set_discipline(v1::ReplayResource::FIFO_PRIORITY);
	}
	v1::Intervention change;
	*change.mutable_event() = input.events(0).id();
	change.set_capacity(1);
	const auto result = causality::simulate(input, {change}, true);
	ASSERT_EQ(result.status(), "predicted_regression");
	EXPECT_FALSE(result.has_benefit_ns());
	EXPECT_EQ(result.effects_size(), 1);
	EXPECT_NE(result.GetDescriptor()->FindFieldByName("signed_delta_ns"), nullptr);
	EXPECT_EQ(result.signed_delta_ns(), -45000000);
	ASSERT_EQ(result.effects_size(), 1);
	EXPECT_EQ(result.effects(0).standalone_delta_ns(), -45000000);
	EXPECT_FALSE(result.effects(0).has_standalone_benefit_ns());
	EXPECT_FALSE(result.has_benefit_bounds());
	auto record = testing::approved(input, {"svc", 1, 0, 1}, 80000000, 125000000);
	auto predict = [&] {
		return validated_simulation(input, record.diagnosis_id, {change}, &record, testing::publication(), 1);
	};
	EXPECT_EQ(predict().status(), "incomplete_resource_pool");
	for (auto& e : *input.mutable_events()) {
		e.set_replay_release_ns(0);
		if (!e.has_replay_resource())
			continue;
		auto* pool = e.mutable_replay_resource();
		pool->set_members_complete(true);
		pool->set_no_external_occupancy(true);
		pool->set_initially_empty(true);
		pool->set_service_excludes_queueing(true);
		pool->set_non_preemptive(true);
	}
	record = testing::approved(input, {"svc", 1, 0, 1}, 80000000, 125000000);
	const auto regression = predict();
	EXPECT_EQ(regression.status(), "predicted_regression") << regression.DebugString();
	EXPECT_EQ(regression.signed_delta_ns(), -45000000);
	EXPECT_FALSE(regression.has_benefit_ns());
	EXPECT_EQ(regression.validation().ci95_upper_ns(), -45000000);
}

TEST(ReplayDiscipline, QuorumUsesCompletionOrderAndChecksAllAlternatives) {
	using namespace causality;
	std::vector<SimTask> tasks{{.duration_ns = 90, .resource_pool = "gpu"},
	                           {.duration_ns = 9, .resource_pool = "gpu", .release_ns = 1},
	                           {.duration_ns = 7, .release_ns = 5},
	                           {.duration_ns = 3, .prerequisites = {0, 1, 2}, .minimum_ready = 2}};
	EXPECT_EQ(simulate_discrete_events(tasks, {{"gpu", 2}}, 3).makespan_ns, 15u);
	EXPECT_EQ(simulate_discrete_events(tasks, {{"gpu", 1}}, 3).makespan_ns, 93u);
	EXPECT_EQ(simulate_discrete_events(tasks, {{"gpu", 1}}, 3, {{0, 85}}).makespan_ns, 15u);
	tasks[0].prerequisites = {3};
	EXPECT_EQ(simulate_discrete_events(tasks, {{"gpu", 2}}, 3).status, "causal_cycle");
	tasks[3].prerequisites = {1, 1, 2};
	EXPECT_EQ(simulate_discrete_events(tasks, {{"gpu", 2}}, 3).status, "invalid_graph");
	tasks[3].minimum_ready = 4;
	EXPECT_EQ(simulate_discrete_events(tasks, {{"gpu", 2}}, 3).status, "invalid_quorum");
}

TEST(CalibrationScope, ReleasesConstrainFixedGraphAndResourceTiesUseStableEventKeys) {
	using namespace causality;
	std::vector<DagNode> graph{{20, {1}, 45}, {60, {}}};
	const auto path = critical_path(graph, 0, {{1, 30}});
	ASSERT_EQ(path.duration, 65);
	EXPECT_EQ(path.slack_ns.at(1), 15);
	IncrementalDag dag(std::move(graph), 0);
	EXPECT_EQ(dag.duration(), 80);
	EXPECT_EQ(dag.replay({{1, 30}}), 65);
	std::vector<SimTask> tasks{{.duration_ns = 20, .resource_pool = "gpu", .release_ns = 10, .source = "z"},
	                           {.duration_ns = 15, .resource_pool = "gpu", .release_ns = 10, .source = "a"},
	                           {.duration_ns = 200}};
	auto serial = simulate_discrete_events(tasks, {{"gpu", 1}}, 0);
	ASSERT_TRUE(serial.valid);
	EXPECT_EQ(serial.makespan_ns, 45u);
	EXPECT_EQ(serial.start_ns.at(0), 25u);
	tasks[0].priority = 5;
	EXPECT_EQ(simulate_discrete_events(tasks, {{"gpu", 1}}, 0).makespan_ns, 30u);
}

TEST(CalibrationScope, CategoryCanBeImportedAndCannotMixWithEventReduction) {
	const auto record = config::parse<Calibration>("diagnosis_id: " + std::string(64, 'a') + R"(
revision: 3
observed_baseline_ns: 100
observed_scenario_ns: 50
interventions:
  - {match_operation: RESOURCE_SERVICE, speedup_percent: 50}
)");
	auto request = record.changes();
	ASSERT_EQ(request.size(), 1u);
	EXPECT_EQ(request[0].speedup_percent(), 50u);
	EXPECT_EQ(request[0].match_operation(), "RESOURCE_SERVICE");
	EXPECT_FALSE(request[0].has_event());
	EXPECT_TRUE(calibrated_model(serial_services(), record.diagnosis_id, {record}, request).calibrated);
}

}  // namespace
}  // namespace etrace::query
