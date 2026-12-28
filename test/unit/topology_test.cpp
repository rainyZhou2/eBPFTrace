#include <gtest/gtest.h>

#include "analysis/storage_io.h"
#include "causality/impact.h"

namespace etrace::causality {
namespace {

v1::Identity endpoint(std::string kind, int generation = 1) {
	v1::Identity r;
	r.set_kind(kind);
	r.set_scope("host");
	r.set_opaque_id("id");
	r.set_generation(generation);
	return r;
}

v1::Event record(std::string source, int64_t ns) {
	v1::Event e;
	e.set_host_id("host");
	e.set_job_id("job");
	e.set_provider("etrace-storage");
	e.set_schema_version(1);
	e.set_contract_revision(1);
	e.mutable_id()->set_source_instance(source);
	e.mutable_id()->set_sequence(1);
	auto& t = *e.mutable_stamp();
	t.set_domain("unix");
	t.set_raw_ns(ns);
	t.set_normalized_ns(ns);
	t.set_uncertainty_ns(0);
	t.set_calibration_epoch(1);
	return e;
}

v1::Event placement(std::string source, int generation, int64_t begin, int64_t finish, int64_t observed) {
	auto e = record(source, observed);
	auto& b = *e.mutable_topology_binding();
	*b.mutable_resource_a() = endpoint("storage_target");
	*b.mutable_resource_b() = endpoint("nvme", generation);
	b.set_valid_from_ns(begin);
	b.set_valid_until_ns(finish);
	b.set_observed_at_ns(observed);
	b.set_generation(1);
	b.set_source("3fs-sentinel");
	b.set_relation("stored_on");
	b.set_mapping_quality("authoritative");
	b.set_complete(true);
	b.set_snapshot_id(source);
	b.set_policy_hash("policy");
	b.set_cluster("c");
	return e;
}

v1::Event service() {
	auto e = record("server", 60);
	auto& io = *e.mutable_storage_io();
	io.set_phase(v1::StorageIO::DEVICE_SERVICE);
	io.set_request_id("request");
	io.set_checkpoint_id("ckpt");
	io.set_commit_generation(1);
	io.set_shard_id("shard");
	io.set_future_id("future");
	io.set_cluster("c");
	io.set_snapshot_ref("old");
	io.set_placement_version("v1");
	io.set_length(1);
	io.set_attempt(1);
	io.set_outcome(v1::SATISFIED);
	io.set_actual_hit(true);
	io.set_require_topology(true);
	io.set_operation("WRITE");
	io.set_valid_until_ns(90);
	*io.mutable_device() = endpoint("nvme");
	*io.mutable_target() = endpoint("storage_target");
	*io.mutable_end() = record("end", 70).stamp();
	*e.add_resources() = io.device();
	*e.add_resources() = io.target();
	return e;
}

v1::WindowInput history() {
	v1::WindowInput input;
	input.set_job_id("job");
	input.set_tenant("tenant");
	input.set_begin_ns(50);
	input.set_end_ns(100);
	input.set_input_cutoff_ns(200);
	input.set_revision(1);
	*input.add_events() = service();
	*input.add_events() = placement("old", 1, 10, 90, 20);
	*input.add_events() = placement("new", 2, 90, 200, 110);
	*input.mutable_target() = input.events(0).id();
	return input;
}

TEST(Topology, LossIsEvaluatedAgainstTheCompleteContemporaneousSet) {
	auto first = placement("path-one", 1, 20, 90, 25);
	auto& b = *first.mutable_topology_binding();
	b.set_snapshot_id("network");
	b.set_relation("connected_to");
	*b.mutable_resource_a() = endpoint("nic");
	*b.mutable_resource_b() = endpoint("switch");
	b.set_path_set("bond");
	b.set_path_count(2);
	b.set_minimum_paths(1);
	b.set_available(false);
	ASSERT_TRUE(valid(first));
	auto second = first;
	auto& alt = *second.mutable_topology_binding();
	alt.mutable_resource_b()->set_opaque_id("other");
	alt.set_available(true);
	TopologyIndex index;
	index.add(first, false);
	EXPECT_EQ(index.redundancy(b, 50, 70), "unknown");
	index.add(second, false);
	EXPECT_EQ(index.redundancy(b, 50, 70), "degraded");
	EXPECT_EQ(index.redundancy(b, 50, 92), "unknown");
	alt.set_available(false);
	EXPECT_EQ(index.redundancy(b, 50, 70), "unavailable");
}

TEST(Topology, RejectsMalformedAndOtherHostEvidence) {
	auto e = service();
	ASSERT_TRUE(valid(e));
	e.mutable_storage_io()->mutable_device()->set_scope("remote");
	EXPECT_FALSE(valid(e));
	auto binding = placement("old", 1, 10, 90, 20);
	ASSERT_TRUE(valid(binding));
	binding.mutable_topology_binding()->mutable_resource_a()->set_scope("remote");
	EXPECT_FALSE(valid(binding));
	binding = placement("old", 1, 10, 10, 20);
	EXPECT_FALSE(valid(binding));
	binding = placement("old", 1, 10, 90, 20);
	binding.mutable_topology_binding()->set_mapping_quality("unknown");
	EXPECT_FALSE(valid(binding));
	binding = placement("old", 1, 10, 90, 20);
	binding.mutable_topology_binding()->set_snapshot_id("/secret");
	EXPECT_FALSE(valid(binding));
	binding = placement("old", 1, 10, 90, 20);
	binding.mutable_topology_binding()->add_missing_reasons("unconfirmed");
	EXPECT_FALSE(valid(binding));
}

TEST(Topology, ReconstructsAtOperationTimeAndHonoursObservationCutoff) {
	auto input = history();
	v1::Diagnosis d;
	Window window(input, {}, d);
	EXPECT_EQ(window.topology.check(input.events(0)), TopologyStatus::verified);
	EXPECT_EQ(d.coverage().rejected_events(), 0u);
	*input.add_events() = placement("correction", 2, 69, 100, 201);
	v1::Diagnosis before;
	Window pinned(input, {}, before);
	EXPECT_EQ(pinned.topology.check(input.events(0)), TopologyStatus::verified);
	input.set_input_cutoff_ns(201);
	v1::Diagnosis after;
	Window corrected(input, {}, after);
	EXPECT_EQ(corrected.topology.check(input.events(0)), TopologyStatus::ambiguous);
	std::set<std::string> reasons;
	EXPECT_TRUE(storage_dependencies(corrected, input.events(0), reasons).empty());
	EXPECT_TRUE(reasons.contains("ambiguous_topology"));
}

TEST(Topology, RequiresMatchingObjectRouteAndSnapshot) {
	auto input = history();
	auto& object = *input.mutable_events(0)->add_resources();
	object = endpoint("storage_object");
	object.set_scope("c");
	v1::Diagnosis report;
	Window missing(input, {}, report);
	EXPECT_EQ(missing.topology.check(input.events(0)), TopologyStatus::incomplete);
	auto& route = *input.add_events();
	route = placement("old", 1, 10, 90, 20);
	route.mutable_id()->set_source_instance("route");
	auto& binding = *route.mutable_topology_binding();
	binding.set_relation("served_by");
	*binding.mutable_resource_a() = object;
	*binding.mutable_resource_b() = endpoint("storage_target");
	Window complete(input, {}, report);
	EXPECT_EQ(complete.topology.check(input.events(0)), TopologyStatus::verified);
	auto copy = input;
	copy.mutable_events(3)->mutable_topology_binding()->set_snapshot_id("different");
	Window wrong(copy, {}, report);
	EXPECT_EQ(wrong.topology.check(copy.events(0)), TopologyStatus::incomplete);
}

TEST(Topology, SequentialRetryRequiresFailureAndElapsedBackoff) {
	auto input = history();
	auto& current = *input.mutable_events(0);
	auto& request = *current.add_resources();
	request.set_kind("storage_request");
	request.set_scope("job");
	request.set_opaque_id("request");
	request.set_generation(1);
	auto& failed = *input.add_events();
	failed = current;
	failed.mutable_id()->set_source_instance("prior");
	*failed.mutable_stamp() = record("start", 50).stamp();
	*failed.mutable_storage_io()->mutable_end() = record("end", 55).stamp();
	failed.mutable_storage_io()->set_outcome(v1::TIMED_OUT);
	auto& io = *current.mutable_storage_io();
	*io.mutable_retry_after() = failed.id();
	io.set_attempt(2);
	io.set_backoff_ns(5);
	for (int i = 0; i < 5; ++i) {
		auto copy = input;
		if (i == 1)
			copy.mutable_events(0)->mutable_storage_io()->set_backoff_ns(6);
		if (i == 2)
			copy.mutable_events(3)->mutable_storage_io()->set_outcome(v1::SATISFIED);
		if (i == 3)
			copy.mutable_events(3)->mutable_storage_io()->set_offset(128);
		if (i == 4)
			copy.mutable_events(0)->mutable_storage_io()->set_attempt(3);
		v1::Diagnosis out;
		Window window(copy, {}, out);
		std::set<std::string> reasons;
		auto dependencies = storage_dependencies(window, copy.events(0), reasons);
		if (!i) {
			ASSERT_EQ(dependencies.size(), 1u);
			EXPECT_EQ(key(dependencies.front().prerequisite()), key(failed.id()));
			EXPECT_TRUE(storage_binding(window, failed, current, request));
		} else {
			EXPECT_TRUE(dependencies.empty());
			EXPECT_TRUE(reasons.contains("unverified_storage_retry"));
		}
	}
}

TEST(Topology, MappingOnlySupportsExposureNeverAnExecutionDependency) {
	auto input = history();
	input.clear_target();
	input.mutable_events()->DeleteSubrange(0, 1);
	v1::ImpactFilter filter;
	filter.set_input_cutoff_ns(200);
	*filter.mutable_resource() = endpoint("nvme");
	EXPECT_TRUE(solve_impact(input, filter, {}).impact_summary().targets().empty());
	filter.set_include_exposures(true);
	auto result = solve_impact(input, filter, {});
	ASSERT_EQ(result.impact_summary().targets_size(), 1);
	EXPECT_EQ(result.impact_summary().targets(0).strongest_claim(), "L0");
	EXPECT_EQ(result.impact_summary().targets(0).target().source_instance(), "old");
}

}  // namespace
}  // namespace etrace::causality
