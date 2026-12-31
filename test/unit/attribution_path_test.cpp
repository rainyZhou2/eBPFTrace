#include "causality/attribution_path.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <string>

#include "platform/digest.h"

namespace etrace::causality {
namespace {

using IO = v1::StorageIO;

v1::ClockStamp make_stamp(uint64_t ns) {
	v1::ClockStamp s;
	s.set_domain("monotonic");
	s.set_raw_ns(ns);
	s.set_normalized_ns(ns);
	s.set_uncertainty_ns(0);
	s.set_calibration_epoch(1);
	return s;
}

v1::Identity make_identity(const std::string& kind, const std::string& opaque, const std::string& scope,
                           uint64_t generation = 1) {
	v1::Identity id;
	id.set_kind(kind);
	id.set_opaque_id(opaque);
	id.set_scope(scope);
	id.set_generation(generation);
	return id;
}

struct CheckpointStepFixture {
	v1::WindowInput input;
	v1::Identity disk;

	CheckpointStepFixture() {
		input.set_tenant("tenant-prod");
		input.set_job_id("job-train");
		input.set_begin_ns(0);
		input.set_end_ns(1000);
		input.set_revision(5);
		disk = make_identity("nvme", "diskA", "nodeA", 1);
	}

	v1::Event& add_storage(IO::Phase phase, uint64_t begin_ns, uint64_t end_ns, const std::string& host,
	                       const std::string& fragment = {}, uint64_t disk_gen = 1) {
		auto& e = *input.add_events();
		e.set_job_id(input.job_id());
		e.set_host_id(host);
		e.set_schema_version(1);
		e.set_contract_revision(1);
		e.set_provider("etrace-storage");
		e.set_point_predecessors_complete(true);
		e.mutable_id()->set_source_instance("storage-" + std::to_string(input.events_size()));
		e.mutable_id()->set_sequence(1);
		*e.mutable_stamp() = make_stamp(begin_ns);

		auto& io = *e.mutable_storage_io();
		io.set_phase(phase);
		io.set_request_id("req-1");
		io.set_attempt(1);
		io.set_checkpoint_id("ckpt-42");
		io.set_commit_generation(1);
		io.set_future_id("future-42");
		io.set_shard_id("shard-0");
		io.set_cluster("3fs-prod");
		io.set_placement_version("place-v1");
		io.set_snapshot_ref("snap-1");
		io.set_valid_from_ns(0);
		io.set_valid_until_ns(1000);
		io.set_length(4096);
		io.set_operation("WRITE");
		io.set_outcome(v1::SATISFIED);

		if (!fragment.empty()) {
			io.set_fragment_id(fragment);
			io.set_actual_hit(true);
			*io.mutable_device() = make_identity("nvme", "disk" + fragment, host, disk_gen);
			*io.mutable_target() = make_identity("storage_target", "target" + fragment, host, 1);
			*e.add_resources() = io.device();
			*e.add_resources() = io.target();
		}
		if (phase == IO::DEVICE_SERVICE) {
			*io.mutable_end() = make_stamp(end_ns);
		}
		if (phase == IO::REPLICA_ACK || phase == IO::COMMIT) {
			*e.add_resources() = make_identity("checkpoint_shard", "shard-0", input.job_id(), 1);
		}
		if (phase == IO::COMMIT || phase == IO::CONSUME) {
			*e.add_resources() = make_identity("checkpoint_future", "future-42", input.job_id(), 1);
		}
		if (phase == IO::COMMIT) {
			io.set_acknowledgement(v1::ALL);
			io.set_required(1);
		}
		if (phase == IO::CONSUME) {
			io.set_joined(true);
			*io.mutable_join_begin() = make_stamp(10);
		}
		return e;
	}

	void add_independent_controls(v1::Event& seed_service) {
		auto& c = *seed_service.mutable_storage_io()->mutable_controls();
		c.set_context_digest(std::string(64, 'c'));
		c.set_independent(true);

		auto make_ctrl = [&](const std::string& frag, const std::string& host, uint64_t begin_ns,
		                     uint64_t end_ns, v1::EventId* slot) {
			auto& ctrl = add_storage(IO::DEVICE_SERVICE, begin_ns, end_ns, host, frag, 1);
			ctrl.mutable_storage_io()->set_request_id("ctrl-" + frag + "-" + std::to_string(end_ns));
			ctrl.mutable_storage_io()->mutable_controls()->set_context_digest(c.context_digest());
			ctrl.mutable_storage_io()->mutable_controls()->set_independent(true);
			*slot = ctrl.id();
		};
		make_ctrl("A", "nodeA", 1, 9, c.mutable_before());
		make_ctrl("B", "nodeA", 15, 45, c.mutable_local());
		make_ctrl("C", "nodeC", 15, 35, c.mutable_peer());
		make_ctrl("D", "nodeD", 15, 25, c.mutable_healthy_device());
	}

	v1::Event& add_step_consuming(const v1::Event& consume_event, uint64_t step_no = 7, uint32_t rank = 0,
	                              uint64_t attempt = 2) {
		auto& step = *input.add_events();
		step.set_job_id(input.job_id());
		step.set_host_id(consume_event.host_id());
		step.set_schema_version(1);
		step.set_contract_revision(1);
		step.set_provider("etrace-workload");
		step.mutable_id()->set_source_instance("rank-" + std::to_string(rank) + "-trainer");
		step.mutable_id()->set_sequence(step_no);
		*step.mutable_stamp() = consume_event.stamp();

		auto& w = *step.mutable_workload_phase();
		w.set_workload_kind("training");
		w.set_run_key("run-1");
		w.set_unit_key("step-" + std::to_string(step_no));
		w.set_attempt(attempt);
		w.set_phase("STEP");
		w.set_engine_version("torch-2.5");
		w.set_engine_epoch(1);
		w.set_rank(rank);
		w.set_global_step(step_no);
		w.set_microbatch(0);
		w.set_parallel_group("world_all");
		w.set_parallel_mode("DDP");
		w.set_world_size(1);
		w.set_step_contract("ALL");
		w.set_rank_set_digest(sha256_hex("[0]"));
		w.set_measurement_scope("training");
		w.set_operation_id("op-step-" + std::to_string(step_no));
		w.set_result(v1::SATISFIED);
		*w.mutable_boundary_ref() = consume_event.id();
		*w.mutable_end() = make_stamp(200);
		return step;
	}
};

TEST(AttributionPath, ForwardAndReverseAttributionMatchAcrossCheckpointAndStep) {
	CheckpointStepFixture fx;
	auto& service = fx.add_storage(IO::DEVICE_SERVICE, 10, 100, "nodeA", "A", 1);
	auto& ack = fx.add_storage(IO::REPLICA_ACK, 102, 102, "nodeA", "A", 1);
	*ack.mutable_storage_io()->add_accepted() = service.id();
	auto& commit = fx.add_storage(IO::COMMIT, 110, 110, "nodeA");
	*commit.mutable_storage_io()->add_accepted() = ack.id();
	auto& consume = fx.add_storage(IO::CONSUME, 120, 120, "nodeA");
	*consume.mutable_storage_io()->add_accepted() = commit.id();
	fx.add_independent_controls(service);
	auto& step = fx.add_step_consuming(consume, 7, 0, 2);

	v1::ImpactFilter filter;
	*filter.mutable_resource() = fx.disk;
	filter.set_input_cutoff_ns(1000);

	const auto forward = trace_forward_attribution(fx.input, filter);
	EXPECT_EQ(forward.status, "COMPLETE");
	EXPECT_FALSE(forward.truncated);
	EXPECT_TRUE(forward.exhaustive);
	ASSERT_FALSE(forward.ordered_hits.empty());
	EXPECT_EQ(forward.ordered_hits.back().source_instance(), service.id().source_instance());

	auto step_it = std::ranges::find_if(forward.targets, [&](const AttributionTargetSummary& t) {
		return t.target.source_instance() == step.id().source_instance() &&
		       t.target.sequence() == step.id().sequence();
	});
	ASSERT_NE(step_it, forward.targets.end());
	EXPECT_EQ(step_it->key.job_attempt, 2u);
	EXPECT_EQ(step_it->key.resource_generation, 1u);
	EXPECT_EQ(step_it->strongest_claim, "L2");
	ASSERT_TRUE(step_it->delay_bounds.has_value());
	EXPECT_GT(step_it->delay_bounds->lower_ns(), 0u);
	EXPECT_FALSE(step_it->gpu_exposure_bounds.has_value());
	EXPECT_TRUE(step_it->checkpoints.contains("ckpt-42"));
	EXPECT_TRUE(step_it->steps.contains(7u));
	EXPECT_TRUE(step_it->ranks.contains(0u));
	EXPECT_TRUE(step_it->devices.contains("diskA"));
	ASSERT_FALSE(step_it->paths.empty());

	bool saw_request_to_commit = false;
	bool saw_commit_to_workload = false;
	for (const auto& hop : step_it->paths.front()) {
		EXPECT_FALSE(hop.correlation_key_kind.empty());
		EXPECT_FALSE(hop.rule_version.empty());
		EXPECT_LE(hop.begin_ns, hop.end_ns);
		EXPECT_FALSE(hop.evidence_refs.empty());
		if (hop.link_kind == CrossDomainLinkKind::request_to_commit) {
			saw_request_to_commit = true;
		}
		if (hop.link_kind == CrossDomainLinkKind::commit_to_workload) {
			saw_commit_to_workload = true;
		}
	}
	EXPECT_TRUE(saw_request_to_commit);
	EXPECT_TRUE(saw_commit_to_workload);

	v1::WindowInput reverse_input = fx.input;
	*reverse_input.mutable_target() = step.id();
	const auto bidir = verify_bidirectional_attribution(fx.input, filter, reverse_input);
	EXPECT_EQ(bidir.status, BidirectionalStatus::matched) << bidir.reason;
	EXPECT_TRUE(bidir.resource_confirmed_in_reverse);
	EXPECT_FALSE(bidir.verified_reverse_hops.empty());
}

TEST(AttributionPath, K13BackupReplicaAckAndAsyncUnjoinedCheckpointStayExposureOnly) {
	CheckpointStepFixture backup_fx;
	auto& slow_service = backup_fx.add_storage(IO::DEVICE_SERVICE, 10, 110, "nodeA", "A", 1);
	auto& slow_ack = backup_fx.add_storage(IO::REPLICA_ACK, 112, 112, "nodeA", "A", 1);
	*slow_ack.mutable_storage_io()->add_accepted() = slow_service.id();

	auto& fast_service = backup_fx.add_storage(IO::DEVICE_SERVICE, 10, 50, "nodeB", "B", 1);
	auto& fast_ack = backup_fx.add_storage(IO::REPLICA_ACK, 52, 52, "nodeB", "B", 1);
	*fast_ack.mutable_storage_io()->add_accepted() = fast_service.id();

	auto& commit = backup_fx.add_storage(IO::COMMIT, 60, 60, "nodeA");
	commit.mutable_storage_io()->set_acknowledgement(v1::ANY);
	commit.mutable_storage_io()->set_required(1);
	*commit.mutable_storage_io()->add_accepted() = fast_ack.id();
	auto& consume = backup_fx.add_storage(IO::CONSUME, 65, 65, "nodeA");
	*consume.mutable_storage_io()->add_accepted() = commit.id();
	auto& step = backup_fx.add_step_consuming(consume);

	v1::ImpactFilter filter;
	*filter.mutable_resource() = backup_fx.disk;
	filter.set_input_cutoff_ns(1000);
	filter.set_include_exposures(true);

	const auto backup_report = trace_forward_attribution(backup_fx.input, filter);
	for (const auto& t : backup_report.targets) {
		EXPECT_NE(t.target.source_instance(), step.id().source_instance());
		EXPECT_EQ(t.strongest_claim, "L0");
	}

	CheckpointStepFixture async_fx;
	auto& async_service = async_fx.add_storage(IO::DEVICE_SERVICE, 10, 100, "nodeA", "A", 1);
	auto& async_ack = async_fx.add_storage(IO::REPLICA_ACK, 102, 102, "nodeA", "A", 1);
	*async_ack.mutable_storage_io()->add_accepted() = async_service.id();
	auto& async_commit = async_fx.add_storage(IO::COMMIT, 110, 110, "nodeA");
	*async_commit.mutable_storage_io()->add_accepted() = async_ack.id();
	auto& async_consume = async_fx.add_storage(IO::CONSUME, 120, 120, "nodeA");
	*async_consume.mutable_storage_io()->add_accepted() = async_commit.id();
	async_consume.mutable_storage_io()->set_joined(false);
	auto& async_step = async_fx.add_step_consuming(async_consume);

	const auto async_report = trace_forward_attribution(async_fx.input, filter);
	for (const auto& t : async_report.targets) {
		EXPECT_NE(t.target.source_instance(), async_step.id().source_instance());
		EXPECT_EQ(t.strongest_claim, "L0");
	}
}

TEST(AttributionPath, K14RejectsSameResourceIdWithDifferentGeneration) {
	CheckpointStepFixture fx;
	auto& service = fx.add_storage(IO::DEVICE_SERVICE, 10, 100, "nodeA", "A", 2);
	auto& ack = fx.add_storage(IO::REPLICA_ACK, 102, 102, "nodeA", "A", 2);
	*ack.mutable_storage_io()->add_accepted() = service.id();
	auto& commit = fx.add_storage(IO::COMMIT, 110, 110, "nodeA");
	*commit.mutable_storage_io()->add_accepted() = ack.id();
	auto& consume = fx.add_storage(IO::CONSUME, 120, 120, "nodeA");
	*consume.mutable_storage_io()->add_accepted() = commit.id();
	fx.add_step_consuming(consume);

	v1::ImpactFilter stale_filter;
	*stale_filter.mutable_resource() = make_identity("nvme", "diskA", "nodeA", 1);
	stale_filter.set_input_cutoff_ns(1000);

	const auto report = trace_forward_attribution(fx.input, stale_filter);
	EXPECT_TRUE(report.ordered_hits.empty());
	EXPECT_TRUE(report.targets.empty());
}

TEST(AttributionPath, K15AndK16EnforceMissingGpuExposureControlsAndBranchTruncation) {
	CheckpointStepFixture fx;
	auto& service1 = fx.add_storage(IO::DEVICE_SERVICE, 10, 95, "nodeA", "A", 1);
	service1.mutable_storage_io()->set_io_id("ext-1");
	auto* ext1 = service1.mutable_storage_io()->add_extents();
	ext1->set_request_id("req-1");
	ext1->set_attempt(1);
	ext1->set_offset(0);
	ext1->set_length(2048);

	auto& service2 = fx.add_storage(IO::DEVICE_SERVICE, 10, 100, "nodeA", "A", 1);
	service2.mutable_storage_io()->set_io_id("ext-2");
	auto* ext2 = service2.mutable_storage_io()->add_extents();
	ext2->set_request_id("req-1");
	ext2->set_attempt(1);
	ext2->set_offset(2048);
	ext2->set_length(2048);

	auto& ack = fx.add_storage(IO::REPLICA_ACK, 102, 102, "nodeA", "A", 1);
	*ack.mutable_storage_io()->add_accepted() = service1.id();
	*ack.mutable_storage_io()->add_accepted() = service2.id();

	auto& commit = fx.add_storage(IO::COMMIT, 110, 110, "nodeA");
	*commit.mutable_storage_io()->add_accepted() = ack.id();
	auto& consume = fx.add_storage(IO::CONSUME, 120, 120, "nodeA");
	*consume.mutable_storage_io()->add_accepted() = commit.id();
	fx.add_independent_controls(service2);
	service2.mutable_storage_io()->mutable_controls()->set_independent(false);
	auto& step = fx.add_step_consuming(consume);

	auto& unverified_stall = *fx.input.add_events();
	unverified_stall.set_job_id(fx.input.job_id());
	unverified_stall.set_host_id("nodeA");
	unverified_stall.set_schema_version(1);
	unverified_stall.set_provider("etrace-gpu");
	unverified_stall.mutable_id()->set_source_instance("gpu-stall");
	unverified_stall.mutable_id()->set_sequence(1);
	*unverified_stall.mutable_stamp() = make_stamp(130);
	*unverified_stall.mutable_device_stall()->mutable_end() = make_stamp(190);
	*unverified_stall.mutable_device_stall()->mutable_device() = make_identity("gpu", "gpu0", "nodeA", 1);
	unverified_stall.mutable_device_stall()->set_activity_coverage_complete(false);

	v1::ImpactFilter filter;
	*filter.mutable_resource() = fx.disk;
	filter.set_input_cutoff_ns(1000);

	const auto non_independent = trace_forward_attribution(fx.input, filter);
	auto it = std::ranges::find_if(non_independent.targets, [&](const AttributionTargetSummary& t) {
		return t.target.source_instance() == step.id().source_instance();
	});
	ASSERT_NE(it, non_independent.targets.end());
	EXPECT_EQ(it->strongest_claim, "L1");
	EXPECT_FALSE(it->delay_bounds.has_value());
	EXPECT_FALSE(it->gpu_exposure_bounds.has_value());

	SolveBudget tight_budget;
	tight_budget.max_branches = 1;
	const auto truncated_report = trace_forward_attribution(fx.input, filter, tight_budget);
	EXPECT_TRUE(truncated_report.truncated);
	EXPECT_FALSE(truncated_report.exhaustive);

	v1::WindowInput reverse_input = fx.input;
	*reverse_input.mutable_target() = step.id();
	const auto truncated_bidir = verify_bidirectional_attribution(fx.input, filter, reverse_input, tight_budget);
	EXPECT_EQ(truncated_bidir.status, BidirectionalStatus::budget_truncated);
}

TEST(AttributionPath, DetectsBidirectionalWindowMismatchAndComputesInferenceMetricsSafely) {
	CheckpointStepFixture fx;
	auto& service = fx.add_storage(IO::DEVICE_SERVICE, 10, 100, "nodeA", "A", 1);
	auto& ack = fx.add_storage(IO::REPLICA_ACK, 102, 102, "nodeA", "A", 1);
	*ack.mutable_storage_io()->add_accepted() = service.id();
	auto& commit = fx.add_storage(IO::COMMIT, 110, 110, "nodeA");
	*commit.mutable_storage_io()->add_accepted() = ack.id();
	auto& consume = fx.add_storage(IO::CONSUME, 120, 120, "nodeA");
	*consume.mutable_storage_io()->add_accepted() = commit.id();
	auto& step = fx.add_step_consuming(consume);

	v1::ImpactFilter filter;
	*filter.mutable_resource() = fx.disk;
	filter.set_input_cutoff_ns(1000);

	v1::WindowInput wrong_tenant = fx.input;
	*wrong_tenant.mutable_target() = step.id();
	wrong_tenant.set_tenant("other-tenant");
	EXPECT_EQ(verify_bidirectional_attribution(fx.input, filter, wrong_tenant).status,
	          BidirectionalStatus::scope_mismatch);

	v1::WindowInput wrong_revision = fx.input;
	*wrong_revision.mutable_target() = step.id();
	wrong_revision.set_revision(99);
	EXPECT_EQ(verify_bidirectional_attribution(fx.input, filter, wrong_revision).status,
	          BidirectionalStatus::cutoff_mismatch);

	v1::WindowInput inf;
	inf.set_tenant("tenant-inf");
	inf.set_job_id("job-vllm");
	inf.set_begin_ns(0);
	inf.set_end_ns(2000);
	inf.set_revision(1);

	auto add_inf_phase = [&](const std::string& src, uint64_t seq, const std::string& phase, uint64_t attempt,
	                         uint64_t begin_ns, uint64_t end_ns, const std::string& scope,
	                         v1::Outcome outcome = v1::SATISFIED) -> v1::Event& {
		auto& e = *inf.add_events();
		e.set_job_id(inf.job_id());
		e.set_host_id("infer-0");
		e.set_schema_version(1);
		e.set_contract_revision(1);
		e.set_provider("etrace-workload");
		e.mutable_id()->set_source_instance(src);
		e.mutable_id()->set_sequence(seq);
		*e.mutable_stamp() = make_stamp(begin_ns);
		auto& w = *e.mutable_workload_phase();
		w.set_workload_kind("vllm");
		w.set_run_key("serve-1");
		w.set_unit_key("req-77");
		w.set_attempt(attempt);
		w.set_phase(phase);
		w.set_engine_version("vllm-0.6");
		w.set_engine_epoch(1);
		w.set_measurement_scope(scope);
		w.set_input_tokens(256);
		w.set_result(outcome);
		*w.mutable_end() = make_stamp(end_ns);
		return e;
	};

	add_inf_phase("infer", 1, "PREFILL", 1, 10, 90, "server", v1::CANCELLED);
	add_inf_phase("infer", 2, "KV_VERIFIED_HIT", 2, 110, 120, "server")
	        .mutable_workload_phase()
	        ->set_reused_tokens(128);
	add_inf_phase("infer", 3, "FIRST_TOKEN", 2, 100, 160, "server");
	auto& delivered = add_inf_phase("infer", 4, "TOKEN_DELIVERED", 2, 160, 360, "server");
	delivered.mutable_workload_phase()->set_output_tokens(5);
	*inf.mutable_target() = delivered.id();

	const auto server_only = summarize_inference_attribution(inf);
	ASSERT_TRUE(server_only.has_value());
	EXPECT_EQ(server_only->unit_key, "req-77");
	EXPECT_EQ(server_only->request_attempt, 2u);
	EXPECT_FALSE(server_only->client_ttft_ns.has_value());
	ASSERT_TRUE(server_only->server_queue_and_exec_ns.has_value());
	EXPECT_EQ(*server_only->server_queue_and_exec_ns, 60u);
	ASSERT_TRUE(server_only->mean_tpot_ns.has_value());
	EXPECT_EQ(*server_only->mean_tpot_ns, 50u);
	EXPECT_EQ(server_only->verified_reused_tokens, 128u);

	add_inf_phase("client-gw", 1, "CLIENT_FIRST_TOKEN", 2, 95, 165, "client");
	const auto with_client = summarize_inference_attribution(inf);
	ASSERT_TRUE(with_client.has_value());
	ASSERT_TRUE(with_client->client_ttft_ns.has_value());
	EXPECT_EQ(*with_client->client_ttft_ns, 70u);
}

}  // namespace
}  // namespace etrace::causality
