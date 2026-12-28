#include <gtest/gtest.h>
#include <map>
#include "core/causality/evidence.h"

#include "agent/source/fact_pipeline.h"
#include "causality/engine.h"
#include "causality/window.h"
#include "core/causality/facts.h"

namespace etrace::causality {
namespace {
v1::ClockStamp at(uint64_t t) {
	v1::ClockStamp s;
	s.set_domain("unix");
	s.set_calibration_epoch(1);
	s.set_normalized_ns(t);
	s.set_uncertainty_ns(0);
	s.set_raw_ns(t);
	return s;
}

v1::Event event(std::string provider, int seq, int t) {
	v1::Event e;
	e.set_schema_version(1);
	e.set_contract_revision(1);
	e.set_job_id("job");
	e.set_host_id("host");
	e.set_provider(provider);
	e.mutable_id()->set_source_instance(provider);
	e.mutable_id()->set_sequence(seq);
	*e.mutable_stamp() = at(t);
	return e;
}

TEST(ExtendedEvidence, ProgressServiceRequiresRegisteredLocalResources) {
	auto e = event("etrace-pytorch", 1, 20);
	e.mutable_execution()->set_kind(v1::RESOURCE_SERVICE);
	e.mutable_execution()->set_predecessors_complete(true);
	*e.mutable_execution()->mutable_end() = at(40);
	for (auto name : {"gpu", "communication_progress"}) {
		auto* r = e.add_resources();
		r->set_scope("host");
		r->set_kind(name);
		r->set_opaque_id("progress");
		r->set_generation(1);
	}
	ASSERT_TRUE(valid_progress_service(e, "host"));
	EXPECT_FALSE(valid_progress_service(e, "other"));
	e.mutable_resources(0)->set_partial(true);
	EXPECT_FALSE(valid_progress_service(e, "host"));
}

TEST(ExtendedEvidence, PayloadTagsAndPhaseValidationAreStable) {
	for (auto [field, tag] : {std::pair{"device_stall", 31},
	                          {"coverage_manifest", 32},
	                          {"group_membership", 33},
	                          {"storage_io", 34},
	                          {"workload_phase", 35},
	                          {"transfer_segment", 36},
	                          {"batch_membership", 37}}) {
		auto* descriptor = v1::Event::descriptor()->FindFieldByName(field);
		ASSERT_NE(descriptor, nullptr) << field;
		EXPECT_EQ(descriptor->number(), tag);
	}
	auto e = event("etrace-pytorch", 1, 2);
	for (int phase = 0; phase <= 6; ++phase) {
		e.mutable_collective()->set_phase(static_cast<v1::Phase>(phase));
		EXPECT_EQ(valid(e), phase >= 1 && phase <= 5);
	}
	e.set_contract_revision(2);
	e.mutable_collective()->set_phase(v1::DEVICE_READY);
	EXPECT_FALSE(valid(e));
}

TEST(ExtendedEvidence, LegacyFactsStayDeliverableWhenAnExtensionIsUnsupported) {
	agent::FactPipeline pipeline({.host_id = "host", .job_id = "job", .reorder_window_ns = 0});
	for (int i = 1; i <= 20; ++i) {
		auto e = event("source", i, i);
		e.set_contract_revision(i % 2);
		e.mutable_execution()->set_kind(v1::RESOURCE_SERVICE);
		*e.mutable_execution()->mutable_end() = at(i + 1);
		ASSERT_TRUE(pipeline.emit(std::move(e)).ok());
	}
	auto batches = pipeline.drain_batches(100);
	ASSERT_EQ(batches.size(), 2u);
	for (const auto& batch : batches) {
		ASSERT_EQ(batch.events_size(), 10);
		for (const auto& e : batch.events())
			EXPECT_EQ(e.contract_revision(), batch.events(0).contract_revision());
	}
}

TEST(ExtendedEvidence, TerminalPulseAccountsForCommittedBatchesWithoutCountingLaterActivity) {
	agent::FactPipeline pipeline({.host_id = "host", .job_id = "job", .reorder_window_ns = 0});
	for (int i = 1; i <= 2; ++i) {
		auto work = event("etrace-cupti", i, i * 10);
		work.mutable_activity()->set_activity_kind("cuda_kernel");
		*work.mutable_activity()->mutable_end() = at(i * 10 + 1);
		ASSERT_TRUE(pipeline.emit(std::move(work)).ok());
		auto beat = event("etrace-cupti", i, i * 10 + 2);
		beat.mutable_id()->set_source_instance("session");
		auto& device = *beat.add_resources();
		device.set_kind("gpu");
		device.set_scope("host");
		device.set_opaque_id("device");
		device.set_generation(1);
		beat.mutable_activity()->set_activity_kind("coverage_heartbeat");
		auto& pulse = *beat.mutable_activity()->mutable_coverage_heartbeat();
		pulse.set_source("etrace-cupti");
		pulse.set_epoch(1);
		pulse.set_last_seq(i);
		pulse.set_event_count(i);
		pulse.set_agent_persisted(999);
		ASSERT_TRUE(pipeline.emit(std::move(beat)).ok());
	}
	auto batches = pipeline.drain_batches(100);
	ASSERT_EQ(batches.size(), 2u);
	auto& beats = batches.back();
	ASSERT_EQ(beats.events_size(), 2);
	pipeline.update_persisted_counts(beats);
	EXPECT_EQ(beats.events(1).activity().coverage_heartbeat().agent_persisted(), 0u);
	pipeline.persisted(batches.front());
	pipeline.update_persisted_counts(beats);
	for (int i = 0; i < 2; ++i) {
		const auto& pulse = beats.events(i).activity().coverage_heartbeat();
		EXPECT_EQ(pulse.agent_received(), pulse.event_count());
		EXPECT_EQ(pulse.agent_persisted(), pulse.event_count());
	}
}

TEST(ExtendedEvidence, KernelSourcesCanMultiplexTasksButSdkSessionsKeepTheirNamespace) {
	v1::WindowInput input;
	input.set_job_id("job");
	input.set_end_ns(100);
	for (int i = 1; i <= 2; ++i) {
		auto& e = *input.add_events();
		e = event("etrace-linux", i, 10 * i);
		e.mutable_execution()->set_kind(v1::CPU_EXECUTION);
		*e.mutable_execution()->mutable_end() = at(10 * i + 1);
		auto& scope = *e.mutable_execution_scope();
		scope.set_host_boot_id("boot");
		scope.set_host_tgid(i);
		scope.set_namespace_tgid(1);
		scope.set_pid_namespace(i);
		auto& p = *scope.mutable_process();
		p.set_generation(1);
		p.set_kind("process");
		p.set_scope("host");
		p.set_opaque_id("boot:" + std::to_string(i));
		ASSERT_TRUE(valid(e));
	}
	v1::Diagnosis d;
	EXPECT_TRUE(Window(input, {}, d).gaps.empty());
	for (auto& e : *input.mutable_events()) {
		e.set_provider("etrace-cupti");
		e.mutable_id()->set_source_instance("session");
		e.mutable_execution_scope()->set_host_tgid(1);
		e.mutable_execution_scope()->mutable_process()->set_opaque_id("boot:1");
		ASSERT_TRUE(valid(e));
	}
	EXPECT_TRUE(Window(input, {}, d).gaps.contains("session"));
}

TEST(ExtendedEvidence, BatchSurvivesAgentNormalizationAndSerialization) {
	agent::FactPipeline pipeline({.host_id = "host", .job_id = "job", .reorder_window_ns = 0});
	auto e = event("etrace-workload", 1, 20);
	auto* b = e.mutable_batch_membership();
	b->set_run_key("run");
	b->set_batch_id("batch");
	b->set_engine_epoch(1);
	b->set_batch_generation(2);
	b->set_phase("PREFILL");
	b->set_engine_version("v1");
	b->set_result(v1::SATISFIED);
	*b->mutable_end() = at(50);
	auto* m = b->add_members();
	m->set_attempt(1);
	m->set_unit_key("req");
	ASSERT_TRUE(pipeline.emit(e).ok());
	auto batches = pipeline.drain_batches(1000);
	ASSERT_EQ(batches.size(), 1u);
	v1::FactBatch decoded;
	ASSERT_TRUE(decoded.ParseFromString(batches.front().SerializeAsString()));
	ASSERT_EQ(decoded.events_size(), 1);
	EXPECT_EQ(decoded.events(0).SerializeAsString(), e.SerializeAsString());
	*b->add_members() = *m;
	EXPECT_FALSE(pipeline.emit(e).ok());
}

TEST(ExtendedEvidence, OutputMetricsStayBoundToRequestAttempt) {
	v1::WindowInput input;
	input.set_tenant("tenant");
	input.set_job_id("job");
	input.set_revision(1);
	input.set_end_ns(1000);
	auto add = [&](int seq, int t, int attempt, const char* phase, int tokens, int index) {
		auto& e = *input.add_events();
		e = event("etrace-workload", seq, t);
		auto* w = e.mutable_workload_phase();
		w->set_workload_kind("sglang");
		w->set_engine_version("v1");
		w->set_engine_epoch(1);
		w->set_run_key("engine");
		w->set_unit_key("request");
		w->set_measurement_scope("server");
		w->set_attempt(attempt);
		w->set_phase(phase);
		w->set_result(v1::SATISFIED);
		w->set_output_tokens(tokens);
		if (tokens)
			w->set_token_index(index);
		*w->mutable_end() = at(t);
		*input.mutable_target() = e.id();
	};
	add(1, 20, 1, "REQUEST", 0, 0);
	add(2, 40, 2, "REQUEST", 0, 0);
	add(3, 80, 1, "OUTPUT", 1, 0);
	auto single = solve(input);
	ASSERT_EQ(single.claims_size(), 1);
	EXPECT_EQ(single.claims(0).bounds().lower_ns(), 60u);
	add(4, 100, 1, "OUTPUT", 2, 1);
	auto multiple = solve(input);
	std::map<std::string, uint64_t> values;
	for (auto& claim : multiple.claims())
		values.emplace(claim.kind(), claim.bounds().lower_ns());
	EXPECT_EQ(values.at("ttft_ns"), 60u);
	EXPECT_EQ(values.at("tpot_ns"), 10u);
	EXPECT_EQ(values.at("itl_ns"), 20u);
	input.mutable_events(3)->mutable_workload_phase()->set_attempt(2);
	EXPECT_TRUE(solve(input).claims().empty());
}
TEST(ExtendedEvidence, CompletionConsumesOnlyProvenLocalWork) {
	v1::WindowInput input;
	input.set_tenant("tenant");
	input.set_job_id("job");
	input.set_revision(1);
	input.set_end_ns(120);
	auto& activity = *input.add_events();
	activity = event("etrace-cupti", 1, 30);
	activity.mutable_activity()->set_activity_kind("cuda_kernel");
	activity.mutable_activity()->set_predecessors_complete(true);
	*activity.mutable_activity()->mutable_end() = at(80);
	auto& phase = *input.add_events();
	phase = event("etrace-workload", 1, 20);
	auto& w = *phase.mutable_workload_phase();
	w.set_workload_kind("training");
	w.set_engine_epoch(1);
	w.set_engine_version("v1");
	w.set_run_key("train");
	w.set_unit_key("unit");
	w.set_phase("STEP");
	w.set_attempt(1);
	w.set_measurement_scope("server");
	w.set_result(v1::SATISFIED);
	*w.mutable_end() = at(80);
	*w.mutable_boundary_ref() = activity.id();
	*input.mutable_target() = phase.id();
	auto result = solve(input);
	ASSERT_EQ(result.edges_size(), 1) << result.DebugString();
	EXPECT_EQ(result.edges(0).grade(), v1::SEMANTIC);
	EXPECT_EQ(result.critical_path().duration().lower_ns(), 50u);
	EXPECT_EQ(result.status(), "COMPLETE");
	phase.set_host_id("elsewhere");
	EXPECT_EQ(solve(input).status(), "PARTIAL");
	phase.set_host_id("host");
	*w.mutable_end() = at(79);
	EXPECT_EQ(solve(input).status(), "PARTIAL");
	*w.mutable_end() = at(80);
	w.set_step_contract("ALL");
	w.set_parallel_mode("DDP");
	w.set_world_size(2);
	w.set_parallel_group("g");
	w.set_global_step(0);
	w.set_rank(0);
	w.set_rank_set_digest("463f2998327eb3a694145e6014444480b2235be84aa6cfd57871cc64f1cd816c");
	EXPECT_EQ(solve(input).status(), "PARTIAL");
	auto peer = activity;
	peer.set_host_id("remote");
	peer.mutable_id()->set_source_instance("other-device");
	*input.add_events() = peer;
	auto step = phase;
	step.set_host_id("remote");
	step.mutable_id()->set_source_instance("other-rank");
	step.mutable_workload_phase()->set_rank(1);
	*step.mutable_workload_phase()->mutable_boundary_ref() = peer.id();
	*input.add_events() = step;
	auto all = solve(input);
	EXPECT_EQ(all.status(), "COMPLETE") << all.DebugString();
	EXPECT_EQ(all.edges_size(), 2);
	input.mutable_events(3)->mutable_workload_phase()->set_engine_epoch(2);
	EXPECT_EQ(solve(input).status(), "PARTIAL");
	input.mutable_events(3)->mutable_workload_phase()->set_engine_epoch(1);
	input.mutable_events(3)->set_host_id("host");
	input.mutable_events(2)->set_host_id("host");
	*input.mutable_events(3)->mutable_workload_phase()->mutable_end() = at(81);
	EXPECT_EQ(solve(input).status(), "PARTIAL");
}
TEST(ExtendedEvidence, KvConsumptionBindsOnlyTheVerifiedWinningBranch) {
	v1::WindowInput input;
	input.set_tenant("tenant");
	input.set_job_id("job");
	input.set_revision(1);
	input.set_end_ns(100);
	auto phase = [&](const char* name, int t) {
		auto& e = *input.add_events();
		e = event("etrace-workload", input.events_size(), t);
		auto& w = *e.mutable_workload_phase();
		w.set_workload_kind("vllm");
		w.set_engine_epoch(1);
		w.set_engine_version("v1");
		w.set_run_key("run");
		w.set_unit_key("unit");
		w.set_phase(name);
		w.set_attempt(1);
		w.set_measurement_scope("server");
		w.set_result(v1::SATISFIED);
		*w.mutable_end() = at(t + 1);
		w.set_block_id("block");
		w.set_model_id("model");
		w.set_model_version("v1");
		w.set_reuse_token("token");
		w.set_cache_namespace("tenant");
		w.set_kv_generation(1);
		w.set_transfer_id("x");
		w.set_producer("p");
		w.set_consumer("c");
		*input.mutable_target() = e.id();
	};
	phase("KV_TRANSFER_START", 5);
	phase("KV_TRANSFER_END", 20);
	phase("KV_AVAILABLE", 25);
	phase("KV_CONSUME", 30);
	input.mutable_events(3)->mutable_workload_phase()->set_winner("TRANSFER");
	auto verified = solve(input);
	EXPECT_EQ(verified.edges_size(), 3) << verified.DebugString();
	EXPECT_EQ(verified.status(), "COMPLETE");
	input.mutable_events(1)->mutable_workload_phase()->set_kv_generation(2);
	const auto conflict = solve(input);
	EXPECT_EQ(conflict.status(), "PARTIAL");
	EXPECT_TRUE(conflict.edges().empty());
	ASSERT_FALSE(conflict.evidence_gaps().empty());
	EXPECT_EQ(conflict.evidence_gaps(0).code(), "kv_evidence_missing");
	EXPECT_EQ(conflict.evidence_gaps(0).recoverability(), "historical_evidence_required");
}
TEST(ExtendedEvidence, VerifiesRemoteVisibilityAndConsumerSeparately) {
	v1::WindowInput input;
	input.set_tenant("tenant");
	input.set_job_id("job");
	input.set_revision(1);
	input.set_end_ns(100);
	using Segment = v1::TransferSegment;
	for (int i = 1; i <= 3; ++i) {
		auto& e = *input.add_events();
		e = event("etrace-transport", i == 1 ? 1 : i - 1, i * 10);
		e.set_host_id(i == 1 ? "a" : "b");
		e.mutable_id()->set_source_instance(e.host_id());
		auto* resource = e.add_resources();
		resource->set_kind("rdma_transfer");
		resource->set_scope("job");
		resource->set_opaque_id("msg");
		resource->set_generation(2);
		auto* t = e.mutable_transfer_segment();
		t->set_connection_epoch(2);
		t->set_transfer_id("msg");
		t->set_direction("a_to_b");
		t->set_transport("RDMA");
		t->set_operation("SEND");
		t->set_proof(i == 1 ? "posted" : i == 2 ? "recv_cqe" : "consumed");
		t->set_stage(static_cast<Segment::Stage>(i));
		if (i > 1)
			*t->mutable_previous() = input.events(i - 2).id();
		t->set_outcome(v1::SATISFIED);
		t->set_channel(0);
		t->set_segment(0);
		t->set_bytes(1024);
		t->set_exclusive_cq(true);
		t->set_signaled(true);
		t->set_wr_id(0);
		t->set_wr_generation(3);
		for (auto* peer : {t->mutable_src(), t->mutable_dst()}) {
			peer->set_kind("rdma_qp");
			peer->set_scope(peer == t->mutable_src() ? "a" : "b");
			peer->set_opaque_id("qp");
			peer->set_generation(1);
		}
		*input.mutable_target() = e.id();
	}
	auto d = solve(input);
	ASSERT_EQ(d.edges_size(), 2) << d.DebugString();
	EXPECT_EQ(d.edges(1).grade(), v1::SEMANTIC);
	auto* post = input.mutable_events(0)->mutable_transfer_segment();
	post->set_transport("SOCKET");
	EXPECT_NE(solve(input).status(), "COMPLETE");
	post->set_transport("RDMA");
	post->set_exclusive_cq(false);
	EXPECT_NE(solve(input).status(), "COMPLETE");
	post->set_exclusive_cq(true);
	post->set_wr_generation(4);
	EXPECT_NE(solve(input).status(), "COMPLETE");
}
}  // namespace
}  // namespace etrace::causality
