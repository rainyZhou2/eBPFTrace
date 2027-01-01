#include <gtest/gtest.h>

#include <algorithm>
#include <sstream>
#include <string>

#include "analysis/chakra.h"
#include "app/replay.h"
#include "causality/attribution_path.h"
#include "causality/collective_graph.h"
#include "causality/engine.h"
#include "causality/incremental.h"
#include "causality/manifest.h"
#include "causality/partition/collective_reduction.h"
#include "causality/partition/execution.h"
#include "causality/solver_policy.h"
#include "causality/stage_replay.h"
#include "core/causality/facts.h"
#include "platform/digest.h"
#include "report/result.h"
#include "testutil.h"

namespace etrace::causality {
namespace {

class CollectiveGraphTest : public ::testing::Test {
protected:
	v1::WindowInput input;
	void SetUp() override {
		input.set_tenant("tenant");
		input.set_job_id("attempt");
		input.set_begin_ns(0);
		input.set_end_ns(100000);
		input.set_revision(1);
	}

	v1::Event& phase(uint32_t rank, v1::Phase kind, uint32_t count, const std::string& op = "all_reduce") {
		auto& event = *input.add_events();
		const std::string host = "h" + std::to_string(rank);
		event.set_schema_version(1);
		event.set_host_id(host);
		event.set_job_id(input.job_id());
		event.set_provider("etrace-pytorch");
		event.mutable_id()->set_source_instance(host + v1::Phase_Name(kind));
		event.mutable_id()->set_sequence(1);
		auto* stamp = event.mutable_stamp();
		stamp->set_domain("unix");
		stamp->set_calibration_epoch(1);
		stamp->set_raw_ns(kind == v1::DEVICE_COMPLETE ? 50000 : 100 + rank);
		stamp->set_normalized_ns(stamp->raw_ns());
		stamp->set_uncertainty_ns(0);
		auto* group = event.add_resources();
		group->set_kind("collective_group");
		group->set_opaque_id("g");
		group->set_generation(1);
		group->set_scope(input.job_id());
		event.set_point_predecessors_complete(true);
		auto* c = event.mutable_collective();
		c->set_rank(rank);
		c->set_group_uuid("g");
		c->set_membership_epoch(1);
		c->set_phase(kind);
		c->set_sequence_namespace("torch_pg:" + op);
		c->set_outcome(v1::SATISFIED);
		c->mutable_operation()->set_name(op);
		c->mutable_operation()->set_dtype("float32");
		c->mutable_operation()->set_count(1);
		c->set_bytes(4);
		for (uint32_t i = 0; i < count; ++i)
			c->add_members(i);
		*input.mutable_target() = event.id();
		return event;
	}

	static void transfer(v1::Event& event, const std::string& token) {
		auto* resource = event.add_resources();
		resource->set_kind("collective_transfer");
		resource->set_opaque_id(token);
		resource->set_generation(1);
		resource->set_scope(event.job_id());
	}

	void proxy_capture() {
		auto& ready = phase(0, v1::DEVICE_READY, 2, "AllReduce");
		phase(1, v1::DEVICE_READY, 2, "AllReduce");
		auto& done = phase(0, v1::DEVICE_COMPLETE, 2, "AllReduce");
		for (auto& event : *input.mutable_events()) {
			event.set_provider("etrace-nccl");
			event.set_contract_revision(1);
			event.mutable_id()->set_source_instance(event.host_id() + "-nccl");
			event.mutable_stamp()->set_domain("unix_proxy");
			event.mutable_stamp()->set_uncertainty_ns(10);
			auto* c = event.mutable_collective();
			c->set_rank_space(v1::RANK_LOCAL);
			c->set_phase_origin("nccl_proxy_callback");
			c->set_sequence_namespace("nccl_v5:AllReduce");
			if (c->phase() == v1::DEVICE_READY)
				c->clear_outcome();
			auto* device = c->mutable_device();
			device->set_kind("gpu");
			device->set_scope(event.host_id());
			device->set_opaque_id("GPU-0");
			device->set_generation(3);
		}
		done.mutable_id()->set_sequence(2);
		*input.mutable_target() = done.id();
		auto* token = ready.add_resources();
		token->set_kind("cuda_external");
		token->set_scope(ready.host_id());
		token->set_opaque_id("123");
		token->set_generation(1);
		auto& kernel = *input.add_events();
		kernel.set_schema_version(1);
		kernel.set_job_id(input.job_id());
		kernel.set_provider("etrace-cupti");
		kernel.set_host_id(ready.host_id());
		kernel.mutable_id()->set_source_instance("activities");
		kernel.mutable_id()->set_sequence(1);
		*kernel.add_resources() = *token;
		*kernel.add_resources() = ready.collective().device();
		*kernel.mutable_stamp() = ready.stamp();
		kernel.mutable_stamp()->set_domain("unix");
		auto& activity = *kernel.mutable_activity();
		activity.set_activity_kind("cuda_nccl_kernel");
		activity.set_predecessors_complete(true);
		*activity.mutable_end() = kernel.stamp();
		activity.mutable_end()->set_raw_ns(50021);
		activity.mutable_end()->set_normalized_ns(50021);
	}

	v1::Event& other_completion() {
		auto& other = *input.add_events();
		other = input.events(2);
		other.set_host_id("h1");
		other.mutable_id()->set_source_instance(input.events(1).id().source_instance());
		other.mutable_collective()->set_rank(1);
		other.mutable_collective()->mutable_device()->set_scope("h1");
		return other;
	}
};

TEST_F(CollectiveGraphTest, ReverseAttributionAuthenticatesEveryInputOfTheReplayedGate) {
	phase(0, v1::DEVICE_READY, 2);
	phase(1, v1::DEVICE_READY, 2);
	phase(0, v1::DEVICE_COMPLETE, 2);
	const auto report = solve(input);
	ASSERT_EQ(report.aggregate_nodes_size(), 1);
	ASSERT_EQ(report.aggregate_edges_size(), 3);
	const auto& gate = report.aggregate_nodes(0);
	v1::ImpactPath path;
	*path.add_refs()->mutable_event() = input.events(0).id();
	path.add_refs()->set_aggregate_id(gate.aggregate_id());
	*path.add_refs()->mutable_event() = input.target();
	auto direct = attribution_path(input, report, {});
	ASSERT_EQ(direct.gates.size(), 1);
	EXPECT_EQ(direct.gates.front().inputs.size(), 2);
	auto reverse = attribution_path(input, report, {}, &path);
	EXPECT_TRUE(reverse.blockers.empty());
	EXPECT_EQ(reverse.gates.size(), 1);
	const auto view = etrace::report::attribution(input, report, {});
	EXPECT_EQ(view.at("collective_witnesses").at(0).at("inputs").size(), 2);
	SolveBudget tiny;
	tiny.max_result_bytes = 16;
	const auto limited = etrace::report::attribution(input, report, tiny);
	EXPECT_TRUE(limited.at("truncated").get<bool>());
	EXPECT_TRUE(limited.at("collective_witnesses").empty());
	auto reject = [&](const v1::Diagnosis& altered) {
		auto result = attribution_path(input, altered, {}, &path);
		EXPECT_FALSE(result.blockers.empty());
		EXPECT_TRUE(result.gates.empty());
	};
	auto changed = report;
	changed.mutable_aggregate_edges(1)->set_grade(v1::CONFLICT);
	reject(changed);
	changed = report;
	changed.mutable_aggregate_nodes(0)->mutable_members(1)->set_rank(0);
	reject(changed);
	changed = report;
	changed.mutable_aggregate_nodes(0)->set_complete(false);
	reject(changed);
	changed = report;
	changed.mutable_aggregate_nodes(0)->mutable_members(1)->set_earliest_ns(0);
	reject(changed);
	changed = report;
	changed.mutable_aggregate_nodes(0)->set_required_member_digest("other");
	reject(changed);
	changed = report;
	auto& altered = *changed.mutable_aggregate_nodes(0);
	altered.mutable_members()->RemoveLast();
	altered.set_ready_bitmap(std::string(1, 1));
	v1::CollectiveActivity subset;
	subset.add_members(0);
	altered.set_required_member_digest(sha256_hex(subset.SerializeAsString()));
	changed.mutable_aggregate_edges()->DeleteSubrange(1, 1);
	reject(changed);
	changed = report;
	*changed.add_aggregate_nodes() = gate;
	reject(changed);
	changed = report;
	changed.mutable_aggregate_edges()->RemoveLast();
	reject(changed);
	path.mutable_refs(1)->set_aggregate_id("another-attempt");
	reject(report);
	path.mutable_refs(1)->set_aggregate_id(gate.aggregate_id());
	input.mutable_events(1)->mutable_collective()->mutable_operation()->set_name("broadcast");
	reject(report);
	input.mutable_events(1)->mutable_collective()->mutable_operation()->set_name("all_reduce");
	input.mutable_events(1)->mutable_collective()->set_membership_epoch(7);
	reject(report);
}

TEST_F(CollectiveGraphTest, ImpactProjectionResolvesCollectiveWithoutRelyingOnSummaryEdges) {
	auto first = phase(0, v1::DEVICE_READY, 2).id();
	phase(1, v1::DEVICE_READY, 2);
	auto target = phase(0, v1::DEVICE_COMPLETE, 2).id();
	input.set_input_cutoff_ns(100000);
	pin_solver_policy(input, {});
	seal_snapshot(input, 100000);
	const auto full = solve(input);
	ASSERT_EQ(full.aggregate_nodes_size(), 1);
	v1::Diagnosis summary;
	auto* match = summary.mutable_impact_summary()->add_targets();
	*match->mutable_target() = target;
	auto* path = match->add_paths();
	*path->add_refs()->mutable_event() = first;
	path->add_refs()->set_aggregate_id(full.aggregate_nodes(0).aggregate_id());
	*path->add_refs()->mutable_event() = target;
	input.clear_target();
	auto check = [&] {
		auto result = etrace::report::attribution(input, summary, {});
		return result.at("derived_reverse_checks").at(0).at("paths").at(0);
	};
	auto proof = check();
	EXPECT_TRUE(proof.at("path_reproduced").get<bool>());
	EXPECT_EQ(proof.at("collective_witnesses").size(), 1);
	path->mutable_refs(1)->set_aggregate_id("unrelated");
	EXPECT_FALSE(check().at("path_reproduced").get<bool>());
}

TEST_F(CollectiveGraphTest, LegacyTorchRanksRemainGlobalDuringRollingUpgrade) {
	phase(0, v1::DEVICE_READY, 2);
	auto& upgraded = phase(1, v1::DEVICE_READY, 2);
	upgraded.set_contract_revision(1);
	upgraded.mutable_collective()->set_rank_space(v1::RANK_GLOBAL);
	phase(0, v1::DEVICE_COMPLETE, 2);
	auto report = solve(input);
	ASSERT_EQ(report.collectives_size(), 1);
	EXPECT_FALSE(report.collectives(0).descriptor_conflict());
	upgraded.mutable_collective()->set_rank_space(v1::RANK_LOCAL);
	auto conflict = solve(input);
	EXPECT_TRUE(conflict.collectives(0).descriptor_conflict());
}

TEST_F(CollectiveGraphTest, TorchGlobalPairPreservesRankAndSequenceZero) {
	auto& send = phase(0, v1::DEVICE_READY, 0);
	auto& receive = phase(2, v1::DEVICE_COMPLETE, 0);
	for (auto* event : {&send, &receive}) {
		auto* c = event->mutable_collective();
		c->add_members(0);
		c->add_members(2);
		c->set_sequence_namespace("torch_pg:p2p:0:2");
		c->mutable_operation()->set_name("point_to_point");
		c->mutable_operation()->set_direction("0->2");
		transfer(*event, "pair");
	}
	auto diagnosis = solve(input);
	ASSERT_EQ(diagnosis.collectives_size(), 1);
	EXPECT_FALSE(diagnosis.collectives(0).descriptor_conflict());
	EXPECT_EQ(diagnosis.collectives(0).propagation_size(), 1);
}

TEST_F(CollectiveGraphTest, PairRejectsChannelAttemptDescriptorAndIdentityConflicts) {
	auto& send = phase(0, v1::DEVICE_READY, 0);
	auto& receive = phase(2, v1::DEVICE_COMPLETE, 0);
	for (auto* event : {&send, &receive}) {
		event->set_provider("etrace-nccl");
		auto* c = event->mutable_collective();
		c->add_members(0);
		c->add_members(2);
		c->set_rank_space(v1::RANK_LOCAL);
		c->set_sequence_namespace("nccl_v5:p2p:0:2");
		c->mutable_operation()->set_name(c->rank() == 0 ? "Send" : "Recv");
		c->mutable_operation()->set_direction(c->rank() == 0 ? "send" : "recv");
		c->mutable_operation()->set_dtype("ncclFloat32");
		transfer(*event, "pair");
	}
	ASSERT_EQ(solve(input).collectives(0).propagation_size(), 1);
	for (int i = 0; i < 10; ++i) {
		auto copy = input;
		auto& c = *copy.mutable_events(1)->mutable_collective();
		switch (i) {
			case 0:
				c.set_channel(3);
				break;
			case 1:
				c.set_attempt(2);
				break;
			case 2:
				c.set_membership_epoch(2);
				break;
			case 3:
				c.mutable_operation()->set_dtype("ncclInt32");
				break;
			case 4:
				c.mutable_operation()->set_count(2);
				break;
			case 5:
				c.set_outcome(v1::CANCELLED);
				break;
			case 6:
				copy.mutable_events(1)->mutable_resources(1)->set_opaque_id("wrong");
				break;
			case 7:
				copy.mutable_events(1)->set_provider("etrace-pytorch");
				break;
			case 8:
				c.set_bytes(8);
				copy.mutable_events(0)->mutable_collective()->set_bytes(8);
				break;
			case 9:
				c.set_role(v1::CollectiveActivity::SEND);
				break;
		}
		const auto result = solve(copy);
		ASSERT_EQ(result.collectives_size(), 1);
		EXPECT_TRUE(result.collectives(0).propagation().empty());
		EXPECT_FALSE(result.unknown_reasons().empty());
	}
}

TEST_F(CollectiveGraphTest, SameSequenceIndependentChannelsAndRetriesDoNotCollide) {
	for (uint32_t i = 0; i < 3; ++i) {
		auto& send = phase(0, v1::DEVICE_READY, 2);
		auto& recv = phase(1, v1::DEVICE_COMPLETE, 2);
		for (auto* e : {&send, &recv}) {
			e->mutable_id()->set_sequence(i + 1);
			auto* c = e->mutable_collective();
			c->set_channel(i % 2);
			c->set_attempt(i / 2);
			c->set_sequence_namespace("torch_pg:p2p:0:1");
			c->mutable_operation()->set_name("point_to_point");
			c->mutable_operation()->set_direction("0->1");
			transfer(*e, "direct");
			if (!i)
				c->set_outcome(v1::CANCELLED);
		}
		*input.mutable_target() = recv.id();
	}
	auto report = solve(input);
	ASSERT_EQ(report.collectives_size(), 1);
	EXPECT_EQ(report.collectives(0).attempt(), 1u);
	ASSERT_EQ(report.collectives(0).propagation_size(), 1) << report.DebugString();
	EXPECT_EQ(report.collectives(0).propagation(0).prerequisite().sequence(), 3u);
}

TEST_F(CollectiveGraphTest, TrustedDigestAndSameProcessGateFrameworkBridge) {
	SolveBudget budget;
	v1::Identity process;
	process.set_kind("process");
	process.set_scope("h0");
	process.set_opaque_id("boot:17");
	process.set_generation(11);
	auto gpu = process;
	gpu.set_kind("gpu");
	gpu.set_opaque_id("card");
	for (bool local : {false, true}) {
		auto& chunk = phase(0, v1::HOST_ARRIVAL, 0);
		chunk.mutable_id()->set_source_instance(local ? "local-group" : "framework-group");
		auto* m = chunk.mutable_group_membership();
		m->set_group_uuid(local ? "nccl-g" : "torch-g");
		m->set_rank_space(local ? v1::RANK_LOCAL : v1::RANK_GLOBAL);
		m->set_epoch(1);
		m->set_count(1);
		auto* binding = m->add_mappings();
		binding->set_global_rank(7);
		binding->set_valid_until_ns(5000);
		*binding->mutable_process() = process;
		*binding->mutable_device() = gpu;
		m->set_digest(sha256_hex(m->SerializeAsString()));
		budget.trusted_memberships.push_back(m->digest());
		m->set_chunk_count(1);
		auto& e = phase(0, v1::HOST_ARRIVAL, 0);
		e.set_provider(local ? "etrace-nccl" : "etrace-pytorch");
		e.mutable_id()->set_source_instance(local ? "backend" : "framework");
		*input.mutable_target() = e.id();
		auto& c = *e.mutable_collective();
		c.set_sequence_namespace(local ? "nccl_v5:AllReduce" : "torch_pg:all_reduce");
		c.mutable_operation()->set_name(local ? "AllReduce" : "all_reduce");
		c.mutable_operation()->set_dtype(local ? "ncclFloat32" : "float32");
		c.set_bridge_id("40");
		c.set_group_uuid(m->group_uuid());
		c.set_membership_ref(m->digest());
		c.set_rank_space(m->rank_space());
		c.set_rank(local ? 0 : 7);
		*c.mutable_device() = gpu;
		auto* scope = e.mutable_execution_scope();
		scope->set_host_tgid(17);
		scope->set_namespace_tgid(1);
		scope->set_pid_namespace(47);
		scope->set_host_boot_id("boot");
		*scope->mutable_process() = process;
		e.mutable_resources(0)->set_opaque_id(m->group_uuid());
		*e.add_resources() = process;
		auto* r = e.add_resources();
		r->set_kind("operation_bridge");
		r->set_opaque_id("40");
		r->set_generation(1);
		r->set_scope(input.job_id());
	}
	auto semantic = [&](const SolveBudget& policy) {
		const auto report = solve(input, policy);
		return std::ranges::any_of(report.edges(), [](const auto& edge) {
			return edge.grade() == v1::SEMANTIC && edge.prerequisite().source_instance() == "framework";
		});
	};
	EXPECT_FALSE(semantic({}));
	EXPECT_TRUE(semantic(budget));
	input.mutable_events(3)->mutable_collective()->set_bridge_id("41");
	EXPECT_FALSE(semantic(budget));
}

TEST_F(CollectiveGraphTest, RemoteConsumeNeedsAnUnbrokenProtocolChain) {
	for (int stage = 1; stage <= 3; ++stage) {
		auto& e = phase(1, v1::HOST_ARRIVAL, 0);
		e.clear_resources();
		e.set_contract_revision(1);
		e.set_provider("etrace-transport");
		e.mutable_id()->set_source_instance("protocol-" + std::to_string(stage));
		e.set_host_id(stage == 1 ? "h0" : "h1");
		auto& t = *e.mutable_transfer_segment();
		t.set_transfer_id("segment");
		t.set_connection_epoch(8);
		t.set_stage(static_cast<v1::TransferSegment::Stage>(stage));
		t.set_transport("RDMA");
		t.set_outcome(v1::SATISFIED);
		t.set_operation("SEND");
		t.set_proof(stage == 1 ? "posted" : stage == 2 ? "recv_cqe" : "consumed");
		t.set_exclusive_cq(true);
		t.set_signaled(true);
		t.set_wr_id(0);
		t.set_wr_generation(1);
		t.set_bytes(4);
		t.set_channel(0);
		t.set_segment(2);
		t.set_direction("initiator_to_peer");
		if (stage > 1)
			*t.mutable_previous() = input.events(stage - 2).id();
		for (auto* endpoint : {t.mutable_src(), t.mutable_dst()}) {
			endpoint->set_kind("rdma_qp");
			endpoint->set_generation(5);
			endpoint->set_scope(endpoint == t.mutable_src() ? "h0" : "h1");
			endpoint->set_opaque_id("qp");
		}
		auto* r = e.add_resources();
		r->set_scope(input.job_id());
		r->set_opaque_id("segment");
		r->set_generation(8);
		r->set_kind("rdma_transfer");
	}
	auto& done = phase(1, v1::DEVICE_COMPLETE, 2, "point_to_point");
	*done.add_resources() = input.events(0).resources(0);
	auto& c = *done.mutable_collective();
	c.set_sequence_namespace("torch_pg:p2p:0:1");
	c.mutable_operation()->set_direction("0->1");
	c.set_role(v1::CollectiveActivity::RECV);
	c.set_src_rank(0);
	c.set_dst_rank(1);
	c.set_transport_id("segment");
	c.set_connection_epoch(8);
	c.set_channel(0);
	c.set_segment(2);
	auto links = [&]() {
		auto report = solve(input);
		return std::ranges::count_if(report.edges(), [](const auto& edge) {
			return edge.grade() == v1::SEMANTIC && edge.relation() == v1::RELATION_TRANSFER_PAIR;
		});
	};
	EXPECT_EQ(links(), 3);
	for (int i = 0; i < 3; ++i)
		input.mutable_events(i)->mutable_transfer_segment()->set_bytes(2);
	EXPECT_EQ(links(), 0);
	v1::Identity size;
	size.set_kind("rdma_segment_bytes");
	size.set_generation(1);
	size.set_scope(input.job_id());
	size.set_opaque_id("2");
	*done.add_resources() = size;
	EXPECT_EQ(links(), 0);
	c.set_phase(v1::TRANSFER);
	EXPECT_EQ(links(), 3);
	c.clear_transport_id();
	c.clear_connection_epoch();
	auto& tag = *done.mutable_resources(1);
	tag.set_kind("rdma_receive");
	tag.set_opaque_id("123:0:0:1:0:2");
	tag.set_generation(c.membership_epoch());
	*input.mutable_events(2)->add_resources() = tag;
	c.set_peer_rank(0);
	EXPECT_EQ(links(), 0);
	done.set_provider("etrace-nccl");
	done.set_contract_revision(1);
	c.set_sequence_namespace("nccl_v5:p2p:0:1");
	c.set_rank_space(v1::RANK_LOCAL);
	c.set_phase_origin("nccl_proxy_callback");
	EXPECT_EQ(links(), 3);
	c.set_attempt(1);
	EXPECT_EQ(links(), 0);
	c.set_attempt(0);
	tag.set_generation(2);
	EXPECT_EQ(links(), 0);
	tag.set_generation(1);
	EXPECT_EQ(links(), 3);
	input.mutable_events(1)->mutable_transfer_segment()->set_transport("socket");
	EXPECT_EQ(links(), 0);
	input.mutable_events(1)->mutable_transfer_segment()->set_transport("RDMA");
	auto second = tag;
	second.set_opaque_id("456:0:0:1:0:2");
	*done.add_resources() = second;
	EXPECT_EQ(links(), 0);
	for (int i = 0; i < 3; ++i) {
		auto& other = *input.add_events();
		other = input.events(i);
		other.mutable_id()->set_sequence(2);
		auto& t = *other.mutable_transfer_segment();
		t.set_transfer_id("second");
		t.set_wr_generation(2);
		other.mutable_resources(0)->set_opaque_id("second");
		if (i)
			t.mutable_previous()->set_sequence(2);
		if (i == 2)
			*other.mutable_resources(1) = second;
	}
	EXPECT_EQ(links(), 0);
	done.mutable_resources(2)->set_opaque_id("4");
	EXPECT_EQ(links(), 6);
	input.mutable_events(5)->mutable_transfer_segment()->set_outcome(v1::ERROR);
	EXPECT_EQ(links(), 0);
}

TEST_F(CollectiveGraphTest, PeerCopyRequiresFullMeasuredByteCountAndOneProcess) {
	auto resource = [](std::string kind, std::string token) {
		v1::Identity r;
		r.set_kind(kind);
		r.set_scope("h1");
		r.set_opaque_id(token);
		r.set_generation(1);
		return r;
	};
	const auto gpu = resource("gpu", "device");
	const auto scope = resource("nccl_copy_scope", "1234");
	auto process = [&](v1::Event& e) {
		auto& context = *e.mutable_execution_scope();
		context.set_host_boot_id("boot");
		context.set_host_tgid(7);
		context.set_namespace_tgid(7);
		context.set_pid_namespace(1);
		*context.mutable_process() = resource("process", "boot:7");
		*context.mutable_device() = gpu;
	};
	for (int i = 1; i <= 2; ++i) {
		auto& work = phase(1, v1::HOST_ARRIVAL, 0);
		work.set_provider("etrace-cupti");
		work.mutable_id()->set_sequence(i);
		work.clear_resources();
		auto& a = *work.mutable_activity();
		a.set_activity_kind("communication_progress");
		a.set_correlation_id(i);
		a.set_stream_sequence(i);
		a.set_predecessors_complete(true);
		work.mutable_stamp()->set_raw_ns(100 * i);
		work.mutable_stamp()->set_normalized_ns(100 * i);
		*a.mutable_end() = work.stamp();
		a.mutable_end()->set_raw_ns(100 * i + 10);
		a.mutable_end()->set_normalized_ns(100 * i + 10);
		process(work);
		auto& s = *work.mutable_execution_scope();
		*s.mutable_context() = resource("cuda_context", "ctx");
		*s.mutable_stream() = resource("cuda_stream", "ctx:5");
		*s.mutable_physical_device() = gpu;
		for (const auto& value : {scope, resource("nccl_recv_bytes", "2"), gpu, resource("peer_gpu", "peer"),
		                          s.context(), s.stream()})
			*work.add_resources() = value;
		ASSERT_TRUE(valid(work));
	}
	auto& done = phase(1, v1::DEVICE_COMPLETE, 2, "Recv");
	done.set_contract_revision(1);
	done.set_provider("etrace-nccl");
	process(done);
	*done.add_resources() = scope;
	auto& c = *done.mutable_collective();
	*c.mutable_device() = gpu;
	c.set_role(v1::CollectiveActivity::RECV);
	c.set_peer_rank(0);
	c.mutable_operation()->set_direction("recv");
	c.set_sequence_namespace("nccl_v5:p2p:0:1");
	c.set_rank_space(v1::RANK_LOCAL);
	c.set_phase_origin("nccl_proxy_callback");
	ASSERT_TRUE(valid(done));
	auto links = [&]() {
		auto report = solve(input);
		return std::ranges::count_if(report.edges(), [](const auto& edge) {
			return edge.grade() == v1::SEMANTIC && edge.relation() == v1::EXECUTION_ORDER;
		});
	};
	EXPECT_EQ(links(), 2);
	auto& second = *input.mutable_events(1);
	second.mutable_resources(1)->set_opaque_id("1");
	EXPECT_EQ(links(), 0);
	second.mutable_resources(1)->set_opaque_id("2");
	second.mutable_resources(3)->set_opaque_id("device");
	EXPECT_EQ(links(), 0);
	second.mutable_resources(3)->set_opaque_id("peer");
	*second.add_resources() = resource("nccl_send_bytes", "2");
	EXPECT_EQ(links(), 0);
	second.mutable_resources()->RemoveLast();
	second.mutable_execution_scope()->mutable_process()->set_generation(2);
	EXPECT_EQ(links(), 0);
}

TEST_F(CollectiveGraphTest, MultiPeerTransferIdentityIsNotRankPhase) {
	for (uint32_t peer : {0U, 1U}) {
		auto& ready = phase(peer, v1::DEVICE_READY, 3);
		auto& receive = phase(2, v1::TRANSFER, 3);
		receive.mutable_id()->set_sequence(peer + 1);
		transfer(ready, std::to_string(peer));
		transfer(receive, std::to_string(peer));
	}
	phase(2, v1::DEVICE_COMPLETE, 3);
	auto diagnosis = solve(input);
	ASSERT_EQ(diagnosis.collectives_size(), 1);
	EXPECT_FALSE(diagnosis.collectives(0).descriptor_conflict());
	EXPECT_EQ(diagnosis.collectives(0).phases_size(), 5);
	EXPECT_EQ(diagnosis.collectives(0).propagation_size(), 2);
}

TEST_F(CollectiveGraphTest, TemporalCutsMergeNonByteAlignedMembership) {
	input.set_end_ns(3000000010LL);
	phase(0, v1::DEVICE_READY, 3);
	auto set_time = [](v1::Event& event, int64_t t) {
		event.mutable_stamp()->set_raw_ns(t);
		event.mutable_stamp()->set_normalized_ns(t);
	};
	set_time(phase(1, v1::DEVICE_READY, 3), 2000000000);
	set_time(phase(2, v1::DEVICE_READY, 3), 2000000001);
	set_time(phase(0, v1::DEVICE_COMPLETE, 3), 3000000000LL);
	auto report = solve(input);
	ASSERT_EQ(report.aggregate_nodes_size(), 1);
	const auto& root = report.aggregate_nodes(0);
	ASSERT_EQ(root.partitions_size(), 2);
	EXPECT_EQ(root.partitions(1).offset(), 1u);
	EXPECT_EQ(root.partitions(1).count(), 2u);
	EXPECT_EQ(root.second_upper_ns(), 2000000000);
	EXPECT_EQ(root.maximum_ready_ns(), 2000000001);
	EXPECT_EQ(root.ready_bitmap(), std::string(1, 7));
}

TEST_F(CollectiveGraphTest, JoinsOnlyProvenAdjacentStagesAtOneCutoff) {
	phase(0, v1::DEVICE_READY, 2);
	const auto anchor = phase(1, v1::DEVICE_READY, 2).id();
	input.set_end_ns(1000);
	input.clear_revision();
	pin_solver_policy(input, {});
	seal_snapshot(input, 100000);
	auto previous = input;
	input.clear_events();
	input.set_begin_ns(1000);
	input.set_end_ns(100000);
	phase(0, v1::DEVICE_COMPLETE, 2);
	seal_snapshot(input, 100000);
	auto report = replay_stages(previous, input);
	ASSERT_NE(report.status(), "FAILED") << report.DebugString();
	ASSERT_EQ(report.aggregate_nodes_size(), 1);
	EXPECT_EQ(report.aggregate_edges_size(), 3);
	EXPECT_EQ(report.manifest().fact_count(), 3u);
	EXPECT_EQ(report.snapshot_ref().size(), 64u);
	EXPECT_EQ(report.snapshot_state(), "offline_replay");
	EXPECT_EQ(key(report.aggregate_nodes(0).members(1).evidence()), key(anchor));
	EXPECT_EQ(report.graph_revision(), 0u);
	EXPECT_EQ(replay_stages(previous, input).SerializeAsString(), report.SerializeAsString());

	auto context = input;
	*context.add_sequence_context() = previous.events(0);
	seal_snapshot(context, 100000);
	EXPECT_EQ(replay_stages(previous, context).manifest().fact_count(), 3u);
	context.mutable_sequence_context(0)->mutable_collective()->set_attempt(7);
	seal_snapshot(context, 100000);
	EXPECT_EQ(replay_stages(previous, context).unknown_reasons(0), "conflicting_stage_context");

	auto bad = previous;
	bad.set_job_id("other");
	EXPECT_EQ(replay_stages(bad, input).status(), "FAILED");
	bad = previous;
	bad.set_end_ns(1001);
	EXPECT_EQ(replay_stages(bad, input).status(), "FAILED");
	bad.set_end_ns(999);
	EXPECT_EQ(replay_stages(bad, input).status(), "FAILED");
	bad = previous;
	bad.mutable_manifest()->set_cutoff_ns(100001);
	EXPECT_EQ(replay_stages(bad, input).status(), "FAILED");
	bad = previous;
	bad.mutable_events(0)->mutable_stamp()->set_raw_ns(199);
	EXPECT_EQ(replay_stages(bad, input).status(), "FAILED");
	bad = previous;
	bad.mutable_events(0)->mutable_collective()->set_attempt(2);
	seal_snapshot(bad, 100000);
	EXPECT_EQ(replay_stages(bad, input).status(), "FAILED");
	bad = previous;
	bad.set_truncated(true);
	EXPECT_EQ(replay_stages(bad, input).unknown_reasons(0), "window_too_large");
	SolveBudget small;
	small.max_events = 2;
	EXPECT_EQ(replay_stages(previous, input, small).unknown_reasons(0), "window_too_large");
	previous.clear_manifest();
	EXPECT_EQ(replay_stages(previous, input).status(), "FAILED");
}

TEST_F(CollectiveGraphTest, StageFallbackDebitsReadsAndStopsAtLimit) {
	v1::DiagnosisRequest request;
	request.set_job_id("job");
	request.set_end_ns(600'000'000'000LL);
	request.mutable_target()->set_source_instance("source");
	request.mutable_target()->set_sequence(1);
	SolveBudget budget;
	budget.max_events = 3;
	int reads = 0;
	v1::WindowInput part;
	part.add_events()->mutable_group_membership()->add_mappings();
	auto load = [&](int64_t begin, int64_t, size_t events, size_t bytes) {
		++reads;
		if (!begin) {
			EXPECT_EQ(events, 1u);
			EXPECT_EQ(bytes, budget.max_input_bytes - part.ByteSizeLong());
			return v1::WindowInput{};
		}
		return part;
	};
	auto attempt = [&] { return load_worker_window("tenant", request, 1, request.end_ns(), budget, load); };
	auto fallback = attempt();
	EXPECT_EQ(fallback.status, WindowRead::fallback);
	EXPECT_FALSE(fallback.input.stage_read().fallback_reason().empty());
	ASSERT_EQ(fallback.input.stage_read().slices_size(), 1);
	EXPECT_EQ(fallback.input.stage_read().slices(0).digest().size(), 64u);
	EXPECT_EQ(reads, 2);
	budget.max_events = 2;
	EXPECT_EQ(attempt().status, WindowRead::exhausted);
	EXPECT_EQ(reads, 3);
	std::stop_source cancel;
	budget.stop = cancel.get_token();
	cancel.request_stop();
	EXPECT_EQ(attempt().status, WindowRead::interrupted);
	EXPECT_EQ(reads, 3);
}

TEST_F(CollectiveGraphTest, WorkerStagesRetainOneReplayableSnapshotAndGlobalLimits) {
	constexpr int64_t span = 300'000'000'000LL;
	phase(0, v1::DEVICE_READY, 2);
	auto& next = phase(1, v1::DEVICE_READY, 2);
	next.mutable_stamp()->set_normalized_ns(span + 1);
	next.mutable_stamp()->set_raw_ns(span + 1);
	auto& finish = phase(0, v1::DEVICE_COMPLETE, 2);
	finish.mutable_stamp()->set_normalized_ns(2 * span + 1);
	finish.mutable_stamp()->set_raw_ns(2 * span + 1);
	input.set_end_ns(3 * span);
	input.set_revision(4);
	v1::DiagnosisRequest request;
	request.set_job_id(input.job_id());
	request.set_end_ns(input.end_ns());
	*request.mutable_target() = input.target();
	SolveBudget budget;
	int reads = 0;
	size_t raw_bytes = 0;
	auto load = [&](int64_t begin, int64_t end, size_t events, size_t bytes) {
		EXPECT_EQ(end, input.end_ns() - reads * span);
		EXPECT_EQ(begin, end - span);
		EXPECT_EQ(events, budget.max_events - reads);
		EXPECT_EQ(bytes, budget.max_input_bytes - raw_bytes);
		++reads;
		auto part = input;
		part.set_begin_ns(begin);
		part.set_end_ns(end);
		part.clear_events();
		*part.add_events() = input.events(3 - reads);
		raw_bytes += part.ByteSizeLong();
		return part;
	};
	const auto merged = load_collective_stages("tenant", request, 4, input.end_ns(), budget, load);
	ASSERT_TRUE(merged);
	EXPECT_EQ(reads, 3);
	reads = 0;
	raw_bytes = 0;
	auto persisted = load_worker_window("tenant", request, 4, input.end_ns(), budget, load);
	ASSERT_EQ(persisted.status, WindowRead::staged);
	ASSERT_EQ(persisted.input.stage_read().slices_size(), 3);
	EXPECT_TRUE(verify_manifest(persisted.input));
	EXPECT_EQ(solve(persisted.input, budget).stage_read().slices_size(), 3);
	persisted.input.mutable_stage_read()->mutable_slices(0)->set_events(99);
	EXPECT_FALSE(verify_manifest(persisted.input));
	EXPECT_EQ(reads, 3);
	EXPECT_EQ(merged->revision(), 4u);
	EXPECT_EQ(merged->manifest().fact_count(), 3u);
	auto canonical = input;
	pin_solver_policy(canonical, budget);
	seal_snapshot(canonical, input.end_ns());
	EXPECT_EQ(merged->SerializeAsString(), canonical.SerializeAsString());
	auto artifact = *merged;
	artifact.clear_revision();
	v1::WindowInput restored;
	ASSERT_TRUE(restored.ParseFromString(artifact.SerializeAsString()));
	ASSERT_TRUE(restore_solver_policy(restored, budget));
	restored.set_revision(4);
	const auto report = solve(restored, budget);
	EXPECT_EQ(report.aggregate_edges_size(), 3);
	EXPECT_EQ(report.SerializeAsString(), solve(canonical, budget).SerializeAsString());

	auto attempt = [&] {
		reads = 0;
		raw_bytes = 0;
		return load_collective_stages("tenant", request, 4, input.end_ns(), budget, load);
	};
	budget.max_events = 2;
	EXPECT_FALSE(attempt());
	EXPECT_EQ(reads, 2);
	budget.max_events = 3;
	EXPECT_FALSE(attempt());  // No room for the collective gate.
	budget = {};
	budget.max_input_bytes = 1;
	EXPECT_FALSE(attempt());
	EXPECT_EQ(reads, 1);
	budget = {};
	budget.max_edges = 2;
	EXPECT_FALSE(attempt());
	budget = {};
	request.set_end_ns(span);
	EXPECT_FALSE(attempt());
	EXPECT_EQ(reads, 0);
	request.set_end_ns(input.end_ns());
	request.mutable_impact();
	EXPECT_FALSE(attempt());
	EXPECT_EQ(reads, 0);
}

TEST_F(CollectiveGraphTest, WorkerStagesRejectUnprovenCutsConflictsAndInterruptedLoads) {
	constexpr int64_t span = 300'000'000'000LL;
	phase(0, v1::DEVICE_READY, 1);
	auto& finish = phase(0, v1::DEVICE_COMPLETE, 1);
	finish.mutable_stamp()->set_raw_ns(span + 5);
	finish.mutable_stamp()->set_normalized_ns(span + 5);
	input.set_end_ns(2 * span);
	v1::DiagnosisRequest request;
	request.set_job_id(input.job_id());
	request.set_end_ns(input.end_ns());
	*request.mutable_target() = input.target();
	SolveBudget budget;
	int reads = 0;
	auto attempt = [&](const auto& mutate) {
		reads = 0;
		return load_collective_stages("tenant", request, 1, input.end_ns(), budget,
		                              [&](int64_t begin, int64_t end, size_t, size_t) {
			                              ++reads;
			                              auto part = input;
			                              part.set_begin_ns(begin);
			                              part.set_end_ns(end);
			                              part.clear_events();
			                              *part.add_events() = input.events(begin == 0 ? 0 : 1);
			                              if (begin)
				                              *part.add_sequence_context() = input.events(0);
			                              mutate(part);
			                              return part;
		                              });
	};
	const auto valid = attempt([](auto&) {});
	ASSERT_TRUE(valid);
	EXPECT_EQ(valid->manifest().fact_count(), 2u);
	EXPECT_TRUE(valid->sequence_context().empty());
	EXPECT_FALSE(attempt([](auto& stage) { stage.set_targeted_slice(true); }));
	EXPECT_EQ(reads, 1);
	EXPECT_FALSE(attempt([](auto& stage) { stage.set_truncated(true); }));
	EXPECT_FALSE(attempt([](auto& stage) { stage.set_revision(2); }));
	EXPECT_FALSE(attempt([](auto& stage) { stage.set_tenant("other"); }));
	EXPECT_FALSE(attempt([](auto& stage) { stage.set_end_ns(stage.end_ns() - 1); }));
	EXPECT_FALSE(attempt([](auto& stage) { stage.set_input_cutoff_ns(stage.end_ns() + 1); }));
	EXPECT_FALSE(attempt([](auto& stage) {
		pin_solver_policy(stage, {});
		seal_snapshot(stage, stage.end_ns() + 1);
	}));
	EXPECT_FALSE(attempt([](auto& stage) {
		if (stage.begin_ns())
			stage.mutable_sequence_context(0)->mutable_collective()->set_attempt(1);
	}));
	EXPECT_FALSE(attempt([](auto& stage) {
		if (stage.begin_ns())
			stage.mutable_events(0)->mutable_collective()->set_attempt(1);
	}));
	EXPECT_FALSE(attempt([](auto& stage) {
		if (stage.begin_ns())
			stage.mutable_events(0)->mutable_stamp()->set_uncertainty_ns(6);
	}));
	std::stop_source cancel;
	budget.stop = cancel.get_token();
	EXPECT_FALSE(attempt([&](auto&) { cancel.request_stop(); }));
	EXPECT_EQ(reads, 1);
}

TEST_F(CollectiveGraphTest, ReplayCommandChecksStageAnchorsBeforePublishingOfflineOutput) {
	phase(0, v1::DEVICE_READY, 2);
	phase(1, v1::DEVICE_READY, 2);
	input.set_end_ns(1000);
	input.clear_revision();
	pin_solver_policy(input, {});
	seal_snapshot(input, 100000);
	testing::TempDir dir;
	testing::write_file(dir / "left.pb", input.SerializeAsString());
	input.clear_events();
	input.set_begin_ns(1000);
	input.set_end_ns(100000);
	phase(0, v1::DEVICE_COMPLETE, 2);
	seal_snapshot(input, 100000);
	testing::write_file(dir / "right.pb", input.SerializeAsString());
	std::ostringstream out, err;
	auto replay = [&](const std::string& path) {
		return app::causality_cli::replay({"--input", dir / "right.pb", "--preceding", path}, out, err);
	};
	ASSERT_EQ(replay(dir / "left.pb"), 0) << err.str();
	EXPECT_NE(out.str().find("offline_replay"), std::string::npos);
	out.str("");
	EXPECT_EQ(replay(dir / "right.pb"), 2);
	EXPECT_NE(out.str().find("incompatible_stage_snapshots"), std::string::npos);
}

TEST_F(CollectiveGraphTest, LateRankSurvivesDiscoveryLimit) {
	for (uint32_t i = 0; i < 256; ++i)
		phase(i, v1::DEVICE_READY, 256);
	phase(0, v1::DEVICE_COMPLETE, 256);
	auto diagnosis = solve(input);
	EXPECT_EQ(diagnosis.status(), "COMPLETE");
	EXPECT_FALSE(diagnosis.truncated());
	EXPECT_EQ(diagnosis.nodes_size(), 257);
	ASSERT_EQ(diagnosis.aggregate_nodes_size(), 1);
	const auto& gate = diagnosis.aggregate_nodes(0);
	EXPECT_EQ(diagnosis.aggregate_edges_size(), 257);
	ASSERT_EQ(gate.latest_ranks_size(), 1);
	EXPECT_EQ(gate.latest_ranks(0), 255U);
	EXPECT_EQ(gate.second_ready_ns(), 354);
	EXPECT_EQ(diagnosis.critical_path().critical_node_refs_size(), 258);
	EXPECT_TRUE(diagnosis.critical_path().branches_truncated());
	const auto chakra = export_chakra_et_json(diagnosis);
	EXPECT_NE(chakra.find(gate.aggregate_id()), std::string::npos);
	EXPECT_NE(chakra.find("\"ctrl_deps\":[258]"), std::string::npos);
	SolveBudget budget;
	budget.max_edges = 200;
	diagnosis = solve(input, budget);
	EXPECT_TRUE(diagnosis.truncated());
	EXPECT_FALSE(diagnosis.critical_path().duration().has_upper_ns());
	EXPECT_TRUE(diagnosis.aggregate_edges().empty());
}

TEST_F(CollectiveGraphTest, AllReducePreservesLastMemberAcrossPowerOfTwoBoundaries) {
	for (uint32_t size : {4U, 8U, 16U, 17U, 32U, 64U, 1024U, 4096U}) {
		input.clear_events();
		for (uint32_t i = 0; i < size; ++i)
			phase(i, v1::DEVICE_READY, size);
		phase(0, v1::DEVICE_COMPLETE, size);
		SolveBudget budget;
		if (size == 4096) {
			const auto bounded = solve(input);
			EXPECT_TRUE(bounded.truncated());
			EXPECT_TRUE(bounded.aggregate_edges().empty());
			budget.max_input_bytes = 40 * 1024 * 1024;
		}
		const auto result = solve(input, budget);
		ASSERT_EQ(result.aggregate_nodes_size(), 1);
		ASSERT_EQ(result.aggregate_nodes(0).latest_ranks_size(), 1);
		EXPECT_EQ(result.aggregate_nodes(0).latest_ranks(0), size - 1);
		EXPECT_EQ(result.aggregate_edges_size(), size + 1);
		EXPECT_FALSE(result.truncated());
	}
}

TEST_F(CollectiveGraphTest, HierarchicalShadowChecksOriginalMemberAndPartitionDigests) {
	for (uint32_t i = 0; i < 257; ++i)
		phase(i, v1::DEVICE_READY, 257);
	phase(0, v1::DEVICE_COMPLETE, 257);
	partition::Trial trial{8};
	auto report = partition::compare(input, {}, trial);
	ASSERT_EQ(trial.status, partition::Status::ok);
	ASSERT_EQ(report.aggregate_nodes_size(), 1);
	auto& gate = *report.mutable_aggregate_nodes(0);
	ASSERT_EQ(gate.partitions_size(), 2);
	EXPECT_EQ(partition::check_collective(gate, {}), partition::Status::ok);
	gate.mutable_partitions(0)->set_input_digest(sha256_hex("wrong partition"));
	EXPECT_EQ(partition::check_collective(gate, {}), partition::Status::mismatch);
}

TEST_F(CollectiveGraphTest, UncertaintyAndIncompleteReadySetRemainVisible) {
	phase(0, v1::DEVICE_READY, 3);
	phase(1, v1::DEVICE_READY, 3).mutable_stamp()->set_uncertainty_ns(2);
	phase(2, v1::HOST_ARRIVAL, 3);
	auto target = phase(0, v1::DEVICE_COMPLETE, 3).id();
	IncrementalSolver solver;
	auto report = solver.solve(input);
	ASSERT_EQ(report.aggregate_nodes_size(), 1);
	EXPECT_FALSE(report.aggregate_nodes(0).complete());
	ASSERT_EQ(report.aggregate_nodes(0).missing_ranks_size(), 1);
	EXPECT_EQ(report.aggregate_nodes(0).missing_ranks(0), 2U);
	EXPECT_FALSE(report.critical_path().duration().has_upper_ns());
	EXPECT_TRUE(report.aggregate_edges().empty());
	auto& last = phase(2, v1::DEVICE_READY, 3);
	*input.mutable_target() = target;
	input.set_revision(2);
	report = solver.solve(input);
	ASSERT_EQ(report.aggregate_nodes_size(), 1);
	EXPECT_TRUE(report.aggregate_nodes(0).complete());
	EXPECT_EQ(report.aggregate_nodes(0).latest_ranks_size(), 2);
	last.mutable_collective()->set_membership_epoch(2);
	input.set_revision(3);
	report = solver.solve(input);
	EXPECT_TRUE(report.aggregate_edges().empty());
	EXPECT_EQ(report.status(), "PARTIAL");
}

TEST_F(CollectiveGraphTest, NcclProxyMidpointsDoNotOrderOverlappingObservations) {
	phase(0, v1::DEVICE_READY, 2);
	auto& late = phase(1, v1::DEVICE_READY, 2);
	auto& done = phase(0, v1::DEVICE_COMPLETE, 2);
	for (auto& event : *input.mutable_events()) {
		event.set_provider("etrace-nccl");
		event.set_host_id("same-host");
		event.mutable_stamp()->set_domain("unix_proxy");
		event.mutable_collective()->set_phase_origin("nccl_proxy_callback");
		event.mutable_collective()->set_sequence_namespace("nccl_v5:AllReduce");
	}
	late.mutable_stamp()->set_raw_ns(60000);
	late.mutable_stamp()->set_normalized_ns(60000);
	late.mutable_stamp()->set_uncertainty_ns(8000);
	done.mutable_stamp()->set_uncertainty_ns(4000);
	auto conflict = [](const auto& report) {
		return std::ranges::count(report.unknown_reasons(), "clock_order_conflict");
	};
	const auto overlap = solve(input);
	EXPECT_EQ(conflict(overlap), 0);
	ASSERT_EQ(overlap.aggregate_nodes_size(), 1);
	EXPECT_EQ(overlap.aggregate_nodes(0).maximum_ready_ns(), 52000);
	EXPECT_EQ(overlap.aggregate_edges_size(), 3);
	EXPECT_FALSE(overlap.has_peer_gpu_impact_ns());
	EXPECT_FALSE(overlap.has_critical_path_delay_ns());

	late.mutable_stamp()->set_uncertainty_ns(3000);
	const auto disjoint = solve(input);
	EXPECT_EQ(conflict(disjoint), 1);
	EXPECT_TRUE(disjoint.aggregate_edges().empty());

	late.mutable_stamp()->set_uncertainty_ns(8000);
	for (auto& event : *input.mutable_events())
		event.mutable_stamp()->set_domain("monotonic");
	const auto local = solve(input);
	EXPECT_EQ(conflict(local), 1);
	EXPECT_TRUE(local.aggregate_edges().empty());
}

TEST_F(CollectiveGraphTest, NcclProxyEarlyCompletionPreservesBothClockAndKernelEvidence) {
	proxy_capture();
	auto& late = *input.mutable_events(1)->mutable_stamp();
	late.set_raw_ns(60000);
	late.set_normalized_ns(60000);
	auto* dependency = input.mutable_events(2)->add_dependencies();
	dependency->set_relation(v1::COLLECTIVE_PHASE);
	*dependency->mutable_prerequisite() = input.events(0).id();
	*dependency->mutable_resource() = input.events(0).resources(0);
	const auto raw = input.SerializeAsString();
	const auto report = solve(input);
	EXPECT_EQ(input.SerializeAsString(), raw);
	EXPECT_EQ(report.status(), "PARTIAL");
	EXPECT_EQ(std::ranges::count(report.unknown_reasons(), "clock_order_conflict"), 1);
	EXPECT_EQ(std::ranges::count(report.unknown_reasons(), "nccl_proxy_early_completion"), 1);
	EXPECT_TRUE(report.aggregate_edges().empty());
	EXPECT_TRUE(std::ranges::none_of(report.edges(), [](const auto& e) { return e.grade() == v1::SEMANTIC; }));
	ASSERT_EQ(report.aggregate_nodes_size(), 1);
	EXPECT_TRUE(report.aggregate_nodes(0).complete());
	ASSERT_EQ(report.collectives_size(), 1);
	EXPECT_TRUE(report.collectives(0).incomplete());
	EXPECT_TRUE(report.root_candidates().empty());
	EXPECT_FALSE(report.has_peer_gpu_impact_ns());
	EXPECT_FALSE(report.has_critical_path_delay_ns());
	const auto& gaps = report.evidence_gaps();
	auto matches = [](const auto& gap) { return gap.code() == "nccl_proxy_early_completion"; };
	ASSERT_EQ(std::ranges::count_if(gaps, matches), 1);
	const auto& gap = *std::ranges::find_if(gaps, matches);
	EXPECT_EQ(key(gap.scope()), key(input.events(0).collective().device()));
	EXPECT_EQ(gap.begin_ns(), 50010);
	EXPECT_EQ(gap.end_ns(), 50011);
	ASSERT_EQ(gap.evidence_refs_size(), 3);
	for (auto index : {0, 2, 3}) {
		const auto id = key(input.events(index).id());
		auto exact = [&](const auto& ref) { return key(ref) == id; };
		EXPECT_EQ(std::ranges::count_if(gap.evidence_refs(), exact), 1);
		EXPECT_EQ(std::ranges::count_if(report.evidence_refs(), exact), 1);
	}
	std::reverse(input.mutable_events()->begin(), input.mutable_events()->end());
	EXPECT_EQ(solve(input).SerializeAsString(), report.SerializeAsString());
}

TEST_F(CollectiveGraphTest, NcclProxyUsesStrictDisjointBoundsOnEachReplay) {
	proxy_capture();
	IncrementalSolver solver;
	auto& end = *input.mutable_events(3)->mutable_activity()->mutable_end();
	for (uint64_t uncertainty : {11, 10, 12}) {
		end.set_uncertainty_ns(uncertainty);
		input.set_revision(input.revision() + 1);
		const auto report = solver.solve(input);
		EXPECT_EQ(report.SerializeAsString(), solve(input).SerializeAsString());
		const bool early = uncertainty == 10;
		EXPECT_EQ(report.aggregate_edges_size(), early ? 0 : 3);
		EXPECT_EQ(std::ranges::count(report.unknown_reasons(), "nccl_proxy_early_completion"), early);
		EXPECT_EQ(report.status(), early ? "PARTIAL" : "COMPLETE");
		EXPECT_FALSE(report.has_peer_gpu_impact_ns());
	}
}

TEST_F(CollectiveGraphTest, NcclProxyRejectsAmbiguousOrForeignKernelEvidence) {
	proxy_capture();
	auto reject = [&](auto change) {
		auto copy = input;
		change(copy);
		const auto report = solve(copy);
		EXPECT_EQ(std::ranges::count(report.unknown_reasons(), "nccl_proxy_early_completion"), 0);
	};
	reject([](auto& w) {
		auto& second = *w.add_events();
		second = w.events(3);
		second.mutable_id()->set_sequence(2);
	});
	reject([](auto& w) { *w.mutable_events(0)->add_resources() = w.events(0).resources(1); });
	reject([](auto& w) { *w.mutable_events(3)->add_resources() = w.events(3).resources(1); });
	reject([](auto& w) { w.mutable_events(3)->mutable_resources(1)->set_generation(4); });
	reject([](auto& w) { w.mutable_events(3)->mutable_resources(0)->set_partial(true); });
	reject([](auto& w) { w.mutable_events(3)->set_host_id("h1"); });
	reject([](auto& w) { w.mutable_events(3)->set_provider("other"); });
	reject([](auto& w) { w.mutable_events(3)->mutable_activity()->set_activity_kind("cuda_kernel"); });
	reject([](auto& w) { w.mutable_events(3)->mutable_activity()->mutable_end()->set_calibration_epoch(2); });
	reject([](auto& w) { w.mutable_events(3)->mutable_stamp()->set_normalized_ns(310); });
	reject([](auto& w) { w.mutable_events(0)->set_contract_revision(0); });
	reject([](auto& w) { w.mutable_events(0)->mutable_collective()->set_phase_origin("host_callback"); });
	reject([](auto& w) { w.mutable_events(0)->mutable_id()->set_source_instance("other"); });
	reject([](auto& w) { w.mutable_events(2)->mutable_collective()->mutable_device()->set_generation(4); });
	reject([](auto& w) { w.set_targeted_slice(true); });
}

TEST_F(CollectiveGraphTest, NcclProxyRequiresConsistentScopeWhenPresent) {
	proxy_capture();
	auto& scope = *input.mutable_events(0)->mutable_execution_scope();
	scope.set_host_boot_id("boot");
	scope.set_host_tgid(7);
	scope.set_namespace_tgid(7);
	scope.set_pid_namespace(1);
	auto& process = *scope.mutable_process();
	process.set_kind("process");
	process.set_scope("h0");
	process.set_opaque_id("boot:7");
	process.set_generation(1);
	*scope.mutable_device() = input.events(0).collective().device();
	*input.mutable_events(2)->mutable_execution_scope() = scope;
	auto conflicts = [&] {
		const auto report = solve(input);
		EXPECT_EQ(report.coverage().rejected_events(), 0u);
		return std::ranges::count(report.unknown_reasons(), "nccl_proxy_early_completion");
	};
	EXPECT_EQ(conflicts(), 0);
	auto& kernel = *input.mutable_events(3)->mutable_execution_scope();
	kernel = scope;
	*kernel.mutable_physical_device() = scope.device();
	EXPECT_EQ(conflicts(), 1);
	kernel.mutable_process()->set_generation(2);
	EXPECT_EQ(conflicts(), 0);
}

TEST_F(CollectiveGraphTest, NcclProxyLocalContradictionSurvivesMissingRemoteReady) {
	proxy_capture();
	input.mutable_events()->DeleteSubrange(1, 1);
	const auto report = solve(input);
	EXPECT_EQ(report.status(), "PARTIAL");
	EXPECT_EQ(std::ranges::count(report.unknown_reasons(), "missing_device_ready"), 1);
	EXPECT_EQ(std::ranges::count(report.unknown_reasons(), "nccl_proxy_early_completion"), 1);
	EXPECT_TRUE(report.aggregate_edges().empty());
	EXPECT_TRUE(std::ranges::none_of(report.edges(), [](const auto& e) { return e.grade() == v1::SEMANTIC; }));
}

TEST_F(CollectiveGraphTest, NcclProxyDoesNotPublishSkewFromAnUnvisitedEarlyPeer) {
	proxy_capture();
	*input.mutable_target() = other_completion().id();
	const auto report = solve(input);
	ASSERT_EQ(report.status(), "COMPLETE") << report.DebugString();
	ASSERT_EQ(report.collectives_size(), 1);
	EXPECT_TRUE(report.collectives(0).has_device_ready_skew());
	EXPECT_FALSE(report.collectives(0).has_device_complete_skew());
	EXPECT_TRUE(report.evidence_gaps().empty());
	ASSERT_EQ(report.aggregate_edges_size(), 3);
	EXPECT_EQ(key(report.aggregate_edges(2).dependent().event()), key(input.target()));
	EXPECT_EQ(report.aggregate_edges(2).grade(), v1::SEMANTIC);

	input.mutable_events(3)->mutable_activity()->mutable_end()->set_uncertainty_ns(11);
	const auto compatible = solve(input);
	ASSERT_EQ(compatible.status(), "COMPLETE");
	ASSERT_EQ(compatible.collectives_size(), 1);
	EXPECT_TRUE(compatible.collectives(0).has_device_complete_skew());
	ASSERT_GT(compatible.candidate_scans(), 0u);
	SolveBudget budget;
	budget.max_candidate_scans = compatible.candidate_scans() - 1;
	const auto limited = solve(input, budget);
	ASSERT_EQ(limited.status(), "COMPLETE");
	EXPECT_FALSE(limited.truncated());
	EXPECT_LE(limited.candidate_scans(), budget.max_candidate_scans);
	ASSERT_EQ(limited.collectives_size(), 1);
	EXPECT_FALSE(limited.collectives(0).has_device_complete_skew());
	EXPECT_EQ(limited.aggregate_edges_size(), 3);
}

TEST_F(CollectiveGraphTest, NcclProxyRequiresCanonicalExternalTokensOnBothSides) {
	proxy_capture();
	auto conflicts = [&](const char* token, uint64_t generation) {
		auto* ready = input.mutable_events(0)->mutable_resources(1);
		auto* kernel = input.mutable_events(3)->mutable_resources(0);
		for (auto* id : {ready, kernel}) {
			id->set_opaque_id(token);
			id->set_generation(generation);
		}
		const auto report = solve(input);
		EXPECT_EQ(report.coverage().rejected_events(), 0u);
		return std::ranges::count(report.unknown_reasons(), "nccl_proxy_early_completion");
	};
	for (const char* token : {"0", "00123", "+123", "-123", "123a", "18446744073709551616"}) {
		SCOPED_TRACE(token);
		EXPECT_EQ(conflicts(token, 1), 0);
	}
	EXPECT_EQ(conflicts("123", 2), 0);
	EXPECT_EQ(conflicts("18446744073709551615", 1), 1);
}

TEST_F(CollectiveGraphTest, NcclProxyCannotUseALocalEdgeWhenTheAggregateDoesNotFit) {
	proxy_capture();
	for (bool explicit_edge : {false, true}) {
		SCOPED_TRACE(explicit_edge);
		if (explicit_edge) {
			auto* binding = input.mutable_events(2)->add_dependencies();
			binding->set_relation(v1::COLLECTIVE_PHASE);
			*binding->mutable_prerequisite() = input.events(0).id();
			*binding->mutable_resource() = input.events(0).resources(0);
		}
		SolveBudget events;
		events.max_events = input.events_size();
		SolveBudget edges;
		edges.max_edges = 2;
		for (const auto& budget : {events, edges}) {
			auto result = solve(input, budget);
			EXPECT_EQ(result.status(), "PARTIAL");
			EXPECT_TRUE(result.truncated());
			EXPECT_TRUE(result.aggregate_edges().empty());
			EXPECT_EQ(std::ranges::count(result.unknown_reasons(), "nccl_proxy_early_completion"), 1);
			EXPECT_TRUE(std::ranges::none_of(result.edges(), [](const auto& e) {
				return e.grade() == v1::SEMANTIC;
			}));
			for (auto index : {0, 2, 3})
				EXPECT_EQ(std::ranges::count_if(result.evidence_refs(), [&](const auto& ref) {
					return key(ref) == key(input.events(index).id());
				}), 1);
		}
	}
}

TEST_F(CollectiveGraphTest, NcclProxyCountsContradictionProofButNotOperationalGapMetadata) {
	proxy_capture();
	auto report = solve(input);
	ASSERT_GE(report.evidence_gaps_size(), 2);
	v1::Diagnosis proof;
	*proof.mutable_collectives() = report.collectives();
	*proof.mutable_aggregate_nodes() = report.aggregate_nodes();
	*proof.mutable_critical_path() = report.critical_path();
	for (const auto& gap : report.evidence_gaps())
		if (gap.code() == "nccl_proxy_early_completion")
			*proof.add_evidence_gaps() = gap;
	ASSERT_EQ(proof.evidence_gaps_size(), 1);
	const auto bytes = proof.ByteSizeLong();
	ASSERT_EQ(report.witness_bytes(), bytes);
	SolveBudget budget;
	budget.max_witness_bytes = bytes;
	EXPECT_EQ(solve(input, budget).SerializeAsString(), report.SerializeAsString());
	v1::Diagnosis scratch;
	Window window(input, budget, scratch);
	detail::bound_report(report, window, budget, nullptr);
	EXPECT_FALSE(report.truncated());
	EXPECT_EQ(report.witness_bytes(), bytes);
	for (size_t limit : {bytes - 1, size_t{0}}) {
		budget.max_witness_bytes = limit;
		const auto partial = solve(input, budget);
		EXPECT_TRUE(partial.truncated());
		EXPECT_LE(partial.witness_bytes(), limit);
		EXPECT_LE(partial.ByteSizeLong(), budget.max_result_bytes);
		EXPECT_EQ(std::ranges::count(partial.unknown_reasons(), "witness_byte_budget_exhausted"), 1);
		EXPECT_TRUE(std::ranges::none_of(partial.evidence_gaps(), [](const auto& gap) {
			return gap.code() == "nccl_proxy_early_completion";
		}));
	}
}

TEST_F(CollectiveGraphTest, NcclProxyLimitsLookupsAndPreservesIndependentOutputs) {
	proxy_capture();
	auto& other = other_completion();
	SolveBudget budget;
	budget.max_candidate_scans = 4;
	detail::Solved result;
	Window window(input, budget, result.diagnosis);
	std::set<const v1::Event*> reached;
	std::set<EventKey> evidence;
	std::set<std::string> reasons;
	result.events = {&input.events(2), &other};
	result.graph.resize(2);
	detail::CollectiveGraph graph(window, budget, result, reached, evidence, reasons);
	EXPECT_EQ(graph.discover(0), detail::CollectiveGraph::Completion::rejected);
	EXPECT_EQ(graph.discover(1), detail::CollectiveGraph::Completion::linked);
	graph.link();
	EXPECT_EQ(window.candidate_scans(), 4u);
	EXPECT_TRUE(result.graph[0].prerequisites.empty());
	EXPECT_EQ(result.graph[1].prerequisites.size(), 1u);
	EXPECT_EQ(result.diagnosis.aggregate_edges_size(), 3);
	EXPECT_EQ(result.diagnosis.evidence_gaps_size(), 1);
	budget.max_candidate_scans = 3;
	detail::Solved limited;
	Window sliced(input, budget, limited.diagnosis);
	limited.events.push_back(&input.events(2));
	detail::CollectiveGraph bounded(sliced, budget, limited, reached, evidence, reasons);
	EXPECT_EQ(bounded.discover(0), detail::CollectiveGraph::Completion::unavailable);
	EXPECT_EQ(sliced.limit_reason(), "candidate_scan_budget_exhausted");
	EXPECT_TRUE(limited.diagnosis.aggregate_edges().empty());
	EXPECT_TRUE(limited.diagnosis.evidence_gaps().empty());
}

TEST_F(CollectiveGraphTest, MultipleConsumersShareOneZeroDurationGate) {
	constexpr uint32_t size = 32;
	for (uint32_t rank = 0; rank < size; ++rank) {
		phase(rank, v1::DEVICE_READY, size);
		phase(rank, v1::DEVICE_COMPLETE, size);
	}
	SolveBudget budget;
	budget.max_edges = 2 * size;
	detail::Solved result;
	Window window(input, budget, result.diagnosis);
	std::set<const v1::Event*> reached;
	std::set<EventKey> evidence;
	std::set<std::string> reasons;
	for (const auto& [id, event] : window.events) {
		if (event->collective().phase() == v1::DEVICE_COMPLETE) {
			reached.insert(event);
			result.positions.emplace(id, result.events.size());
			result.events.push_back(event);
			result.graph.push_back({0, {}});
		}
	}
	detail::CollectiveGraph graph(window, budget, result, reached, evidence, reasons);
	for (size_t i = 0; i < size; ++i)
		EXPECT_EQ(graph.discover(i), detail::CollectiveGraph::Completion::linked);
	graph.link();
	EXPECT_TRUE(reasons.empty());
	EXPECT_EQ(result.diagnosis.aggregate_nodes_size(), 1);
	EXPECT_EQ(result.diagnosis.aggregate_edges_size(), 2 * size);
	ASSERT_EQ(result.graph.size(), 2 * size + 1);
	EXPECT_EQ(result.graph.back().duration, 0U);
	EXPECT_EQ(result.graph.back().prerequisites.size(), size);
	for (size_t i = 0; i < size; ++i)
		EXPECT_EQ(result.graph[i].prerequisites, std::vector<size_t>{2 * size});
}

TEST_F(CollectiveGraphTest, ReusedRankOnAnotherHostCannotCloseGate) {
	phase(0, v1::DEVICE_READY, 2);
	phase(1, v1::DEVICE_READY, 2);
	phase(0, v1::DEVICE_COMPLETE, 2).set_host_id("replacement");
	const auto report = solve(input);
	EXPECT_TRUE(report.aggregate_edges().empty());
	EXPECT_FALSE(report.critical_path().duration().has_upper_ns());
}

TEST_F(CollectiveGraphTest, SparseExchangeRequiresReciprocalNonzeroEntries) {
	for (uint32_t rank : {0U, 1U, 2U})
		phase(rank, v1::DEVICE_READY, 3, "all_to_all_v").mutable_collective()->mutable_exchange();
	auto* sender = input.mutable_events(1)->mutable_collective()->mutable_exchange()->add_sends();
	sender->set_rank(2);
	sender->set_bytes(4);
	auto* target = phase(2, v1::DEVICE_COMPLETE, 3, "all_to_all_v").mutable_collective();
	auto report = solve(input);
	EXPECT_TRUE(report.aggregate_edges().empty());
	EXPECT_EQ(report.status(), "PARTIAL");
	auto* receive = target->mutable_exchange()->add_receives();
	receive->set_rank(1);
	receive->set_bytes(4);
	report = solve(input);
	ASSERT_EQ(report.aggregate_nodes_size(), 1);
	EXPECT_TRUE(report.aggregate_nodes(0).complete());
	ASSERT_EQ(report.aggregate_nodes(0).members_size(), 2);
	EXPECT_EQ(report.aggregate_nodes(0).members(0).rank(), 1U);
	receive->set_bytes(8);
	EXPECT_TRUE(solve(input).aggregate_edges().empty());
}

TEST_F(CollectiveGraphTest, ReduceOnlyGatesRoot) {
	for (uint32_t rank : {0U, 1U, 2U})
		phase(rank, v1::DEVICE_READY, 3, "reduce").mutable_collective()->mutable_operation()->set_root(1);
	phase(0, v1::DEVICE_COMPLETE, 3, "reduce").mutable_collective()->mutable_operation()->set_root(1);
	EXPECT_TRUE(solve(input).aggregate_nodes().empty());
	phase(1, v1::DEVICE_COMPLETE, 3, "reduce").mutable_collective()->mutable_operation()->set_root(1);
	EXPECT_EQ(solve(input).aggregate_edges_size(), 4);
}

TEST_F(CollectiveGraphTest, BroadcastReceiverNeedsOnlyRootAndLocalPreparation) {
	for (uint32_t rank : {0U, 1U, 2U})
		phase(rank, v1::DEVICE_READY, 3, "broadcast").mutable_collective()->mutable_operation()->set_root(0);
	phase(0, v1::DEVICE_COMPLETE, 3, "broadcast").mutable_collective()->mutable_operation()->set_root(0);
	EXPECT_TRUE(solve(input).aggregate_nodes().empty());
	phase(1, v1::DEVICE_COMPLETE, 3, "broadcast").mutable_collective()->mutable_operation()->set_root(0);
	const auto result = solve(input);
	ASSERT_EQ(result.aggregate_nodes_size(), 1);
	ASSERT_EQ(result.aggregate_nodes(0).members_size(), 2);
	EXPECT_EQ(result.aggregate_nodes(0).members(0).rank(), 0U);
	EXPECT_EQ(result.aggregate_nodes(0).members(1).rank(), 1U);
	EXPECT_EQ(result.aggregate_edges_size(), 3);
}

TEST_F(CollectiveGraphTest, PartialSummaryCannotExpandPastScanBudget) {
	phase(0, v1::DEVICE_COMPLETE, 17, "broadcast").mutable_collective()->mutable_operation()->set_root(0);
	SolveBudget budget;
	budget.max_edges = 16;
	const auto result = solve(input, budget);
	EXPECT_TRUE(result.truncated());
	ASSERT_EQ(result.collectives_size(), 1);
	EXPECT_TRUE(result.collectives(0).incomplete());
	EXPECT_TRUE(result.collectives(0).missing_ranks().empty());
	EXPECT_FALSE(result.critical_path().duration().has_upper_ns());
}

TEST_F(CollectiveGraphTest, QuorumRequiresUnambiguousSuccessfulWinners) {
	for (const auto& op : {std::string("any"), std::string("quorum")}) {
		input.clear_events();
		for (uint32_t i = 0; i < 4; ++i)
			phase(i, v1::DEVICE_READY, 4, op);
		input.mutable_events(0)->mutable_collective()->set_outcome(v1::CANCELLED);
		phase(3, v1::DEVICE_COMPLETE, 4, op);
		const int wins = op == "any" ? 1 : 2;
		if (wins == 2)
			for (auto& event : *input.mutable_events())
				event.mutable_collective()->set_quorum(2);
		auto report = solve(input);
		ASSERT_EQ(report.aggregate_nodes_size(), 1);
		EXPECT_EQ(report.aggregate_nodes(0).members_size(), wins);
		EXPECT_EQ(report.aggregate_nodes(0).members(0).rank(), 1U);
		EXPECT_EQ(report.aggregate_edges_size(), wins + 1);
		partition::Trial trial{2};
		partition::compare(input, {}, trial);
		EXPECT_EQ(trial.status, partition::Status::unsupported_gate);
		EXPECT_TRUE(report.edges().empty());
		input.mutable_events(wins + 1)->mutable_stamp()->set_uncertainty_ns(3);
		EXPECT_TRUE(solve(input).aggregate_edges().empty());
	}
}

TEST_F(CollectiveGraphTest, ShardedMembershipIsBoundToRankHostDeviceAndValidity) {
	constexpr uint32_t count = 4097;
	v1::GroupMembership all;
	all.set_group_uuid("g");
	all.set_epoch(1);
	all.set_count(count);
	all.set_rank_space(v1::RANK_GLOBAL);
	for (uint32_t i = 0; i < count; ++i) {
		auto* binding = all.add_mappings();
		binding->set_global_rank(i);
		binding->set_local_rank(i);
		binding->set_valid_until_ns(100000);
		auto* process = binding->mutable_process();
		process->set_kind("process");
		process->set_scope("h" + std::to_string(i));
		process->set_opaque_id("1");
		process->set_generation(1);
		*binding->mutable_device() = *process;
		binding->mutable_device()->set_kind("gpu");
	}
	const auto digest = sha256_hex(all.SerializeAsString());
	const uint32_t shards = (count + 255) / 256;
	for (uint32_t i = 0; i < shards; ++i) {
		auto& event = phase(i, v1::HOST_ARRIVAL, 0);
		event.mutable_id()->set_source_instance("snapshot");
		event.mutable_id()->set_sequence(i + 1);
		event.clear_resources();
		auto* chunk = event.mutable_group_membership();
		chunk->set_group_uuid("g");
		chunk->set_epoch(1);
		chunk->set_count(count);
		chunk->set_rank_space(v1::RANK_GLOBAL);
		chunk->set_chunk_index(i);
		chunk->set_chunk_count(shards);
		chunk->set_digest(digest);
		for (uint32_t j = i * 256; j < std::min(count, (i + 1) * 256); ++j)
			*chunk->add_mappings() = all.mappings(j);
		event.set_host_id("controller");
	}
	for (uint32_t i = 0; i <= count; ++i) {
		auto& event = phase(i % count, i == count ? v1::DEVICE_COMPLETE : v1::DEVICE_READY, 0);
		auto* c = event.mutable_collective();
		c->set_membership_ref(digest);
		c->set_rank_space(v1::RANK_GLOBAL);
		*c->mutable_device() = all.mappings(i % count).device();
		*event.add_resources() = all.mappings(i % count).process();
	}
	const auto report = solve(input);
	ASSERT_EQ(report.aggregate_nodes_size(), 1);
	EXPECT_TRUE(report.aggregate_nodes(0).complete());
	EXPECT_EQ(report.aggregate_edges_size(), count + 1);
	EXPECT_EQ(report.aggregate_nodes(0).latest_ranks(0), count - 1);
	EXPECT_EQ(report.aggregate_nodes(0).membership_refs_size(), shards);
	const auto& root = report.aggregate_nodes(0);
	ASSERT_EQ(root.partitions_size(), shards);
	EXPECT_EQ(root.partition_digest().size(), 64u);
	EXPECT_EQ(root.partitions(shards - 1).count(), 1u);
	EXPECT_EQ(root.partitions(shards - 1).latest_refs_size(), 1);
	EXPECT_EQ(root.second_upper_ns(), 100 + count - 2);
	std::reverse(input.mutable_events()->begin(), input.mutable_events()->end());
	EXPECT_EQ(solve(input).SerializeAsString(), report.SerializeAsString());
	auto duplicate = input.events(input.events_size() - 1);
	duplicate.mutable_id()->set_sequence(shards + 1);
	*input.add_events() = duplicate;
	EXPECT_TRUE(solve(input).aggregate_edges().empty());
	input.mutable_events()->RemoveLast();
	input.mutable_events()->RemoveLast();
	EXPECT_TRUE(solve(input).aggregate_edges().empty());
}

}  // namespace
}  // namespace etrace::causality
