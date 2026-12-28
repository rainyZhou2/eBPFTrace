#include <gtest/gtest.h>

#include <algorithm>
#include <initializer_list>
#include <map>

#include "causality/engine.h"
#include "core/causality/facts.h"

namespace etrace::causality {
namespace {

v1::ClockStamp instant(uint64_t value) {
	v1::ClockStamp t;
	t.set_domain("unix");
	t.set_raw_ns(value);
	t.set_normalized_ns(value);
	t.set_uncertainty_ns(0);
	t.set_calibration_epoch(1);
	return t;
}

class WorkloadGraph : public ::testing::Test {
protected:
	v1::WindowInput input;

	void SetUp() override {
		input.set_job_id("job");
		input.set_tenant("tenant");
		input.set_revision(1);
		input.set_end_ns(500);
	}

	v1::WorkloadPhase& phase(const char* name, int begin, int end, const char* host = "receiver") {
		auto& e = *input.add_events();
		e.set_job_id(input.job_id());
		e.set_host_id(host);
		e.set_provider("etrace-workload");
		e.set_schema_version(1);
		e.set_contract_revision(1);
		e.mutable_id()->set_source_instance(host);
		auto sequence = std::count_if(input.events().begin(), input.events().end(),
		                              [&](const auto& v) { return v.host_id() == host; });
		e.mutable_id()->set_sequence(sequence);
		*e.mutable_stamp() = instant(begin);
		*input.mutable_target() = e.id();
		auto& w = *e.mutable_workload_phase();
		w.set_run_key("run");
		w.set_workload_kind("vllm");
		w.set_engine_epoch(2);
		w.set_engine_version("v1");
		w.set_measurement_scope("server");
		w.set_unit_key("unit");
		w.set_attempt(1);
		w.set_phase(name);
		w.set_result(v1::SATISFIED);
		*w.mutable_end() = instant(end);
		return w;
	}

	v1::WorkloadPhase& train(const char* name, int begin, int end, const char* operation,
	                         std::initializer_list<const char*> parents = {}, const char* host = "receiver") {
		auto& w = phase(name, begin, end, host);
		w.set_workload_kind("training");
		w.set_measurement_scope("training");
		w.set_rank(0);
		w.set_world_size(2);
		w.set_global_step(1);
		w.set_step_contract("LOCAL");
		w.set_parallel_group("group");
		w.set_parallel_mode("PP");
		w.set_operation_id(operation);
		for (const auto* parent : parents)
			w.add_required_operations(parent);
		return w;
	}
};

TEST_F(WorkloadGraph, CrossHostTransferRequiresProducerEpochAndDefiniteOrder) {
	auto kv = [&](const char* name, int at, const char* host) -> auto& {
		auto& w = phase(name, at, at + 1, host);
		w.set_producer_epoch(1);
		w.set_transfer_id("transfer");
		w.set_kv_generation(5);
		w.set_model_version("weights");
		w.set_model_id("model");
		w.set_cache_namespace("cache");
		w.set_block_id("block");
		w.set_reuse_token("verified");
		w.set_producer("producer");
		w.set_consumer("receiver");
		return w;
	};
	auto& send = kv("KV_TRANSFER_START", 1, "producer");
	send.set_engine_epoch(1);
	kv("KV_TRANSFER_END", 10, "receiver");
	kv("KV_AVAILABLE", 11, "receiver");
	auto& use = kv("KV_CONSUME", 13, "receiver");
	use.set_winner("TRANSFER");
	use.set_operation_id("consume");
	auto& output = phase("OUTPUT", 15, 15);
	output.set_output_tokens(1);
	output.set_token_index(0);
	output.add_required_operations("consume");
	EXPECT_EQ(solve(input).edges_size(), 4);
	send.set_engine_epoch(3);
	EXPECT_EQ(solve(input).status(), "PARTIAL");
	send.set_engine_epoch(1);
	send.mutable_end()->set_uncertainty_ns(10);
	EXPECT_EQ(solve(input).status(), "PARTIAL");
}

TEST_F(WorkloadGraph, RequestStageUnionsAndPackedTokenTrigger) {
	phase("REQUEST", 1, 1);
	phase("QUEUE", 1, 9);
	phase("PREFILL", 8, 17);
	phase("PREFILL", 10, 19);
	auto& first = phase("OUTPUT", 20, 20);
	first.set_output_tokens(2);
	first.set_token_index(0);
	auto& second = phase("OUTPUT", 33, 33);
	second.set_output_tokens(2);
	second.set_token_index(2);
	auto& trigger = phase("TPOT", 20, 33);
	trigger.set_output_tokens(4);
	EXPECT_EQ(latency_kind(input.events(6)), "TPOT");
	EXPECT_EQ(latency_duration_ns(input.events(6)), 4);
	std::map<std::string, uint64_t> values;
	auto result = solve(input);
	for (const auto& claim : result.claims())
		values[claim.kind()] = claim.bounds().lower_ns();
	EXPECT_EQ(values["queue_ns"], 8u);
	EXPECT_EQ(values["prefill_ns"], 11u);
	EXPECT_EQ(values["observed_stage_union_ns"], 18u);
	EXPECT_EQ(values["tpot_ns"], 4u);
	trigger.set_output_tokens(5);
	EXPECT_EQ(solve(input).claims_size(), 0);
}

TEST_F(WorkloadGraph, GradientRequiresDistinctContributorsAndExactAttempt) {
	train("BACKWARD", 1, 10, "a");
	auto& b = train("BACKWARD", 12, 20, "b");
	b.set_microbatch(1);
	auto& grad = train("GRADIENT_ACCUMULATION", 21, 24, "g", {"a", "b"});
	grad.set_microbatch(1);
	train("OPTIMIZER", 25, 30, "opt", {"g"}).set_microbatch(1);
	train("STEP", 1, 31, "step", {"opt"}).set_microbatch(1);
	EXPECT_EQ(solve(input).edges_size(), 4);
	b.set_microbatch(0);
	EXPECT_EQ(solve(input).status(), "PARTIAL");
	b.set_microbatch(1);
	b.set_attempt(2);
	EXPECT_EQ(solve(input).status(), "PARTIAL");
	grad.add_required_operations("a");
	EXPECT_FALSE(valid(input.events(2)));
}

TEST_F(WorkloadGraph, BubbleRequiresReadinessFromAdjacentStage) {
	auto& upstream = train("FORWARD", 2, 9, "f", {}, "upstream");
	upstream.set_rank(1);
	auto& bubble = train("PIPELINE_BUBBLE", 5, 10, "wait", {"f"});
	bubble.set_pipeline_stage(1);
	EXPECT_EQ(solve(input).edges_size(), 1);
	bubble.set_pipeline_stage(3);
	EXPECT_TRUE(solve(input).edges().empty());
}

TEST_F(WorkloadGraph, ContentionRequiresExplicitReleaseOfMatchingResource) {
	auto& write = train("CHECKPOINT_WRITE", 1, 15, "write");
	write.set_checkpoint_id("id");
	write.set_resource_id("nic");
	write.set_global_step(0);
	auto& wait = train("CHECKPOINT_CONTENTION", 10, 16, "waiting", {"write"});
	wait.set_checkpoint_id("id");
	wait.set_resource_id("nic");
	EXPECT_EQ(solve(input).edges_size(), 1);
	wait.set_resource_id("disk");
	EXPECT_TRUE(solve(input).edges().empty());
}

TEST_F(WorkloadGraph, ExpertNeedsMatchingRouteAndCount) {
	auto& route = train("MOE_ROUTE", 1, 5, "route");
	route.set_parallel_mode("MOE");
	route.set_expert_id(0);
	route.set_routed_tokens(42);
	auto& expert = train("MOE_EXPERT", 8, 10, "expert", {"route"}, "other");
	expert.set_parallel_mode("MOE");
	expert.set_rank(1);
	expert.set_expert_id(0);
	expert.set_routed_tokens(42);
	auto& combine = train("MOE_COMBINE", 11, 12, "combine", {"expert"});
	combine.set_parallel_mode("MOE");
	EXPECT_EQ(solve(input).edges_size(), 2);
	expert.set_routed_tokens(41);
	EXPECT_EQ(solve(input).status(), "PARTIAL");
}

}  // namespace
}  // namespace etrace::causality
