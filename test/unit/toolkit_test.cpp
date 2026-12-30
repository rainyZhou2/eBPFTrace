#include <gtest/gtest.h>

#include "analysis/path_witness.h"
#include "causality/attribution_path.h"
#include "causality/manifest.h"
#include "causality/solver_policy.h"
#include "recorder/validate.h"
#include "toolkit/analyze.h"
#include "toolkit/window_builder.h"

namespace etrace::toolkit {
namespace {
using namespace causality;
namespace f = causality::v1;

f::FactBatch fixture_facts() {
	recorder::ArchiveReader reader(ETRACE_SOURCE_DIR "/test/toolkit/golden/wait.etrace");
	f::FactBatch b;
	for (const auto& item : reader.index().frames())
		if (item.kind() == recorder::pb::FACT_BATCH)
			recorder::validation::parse(b, reader.read(item.ordinal()));
	return b;
}

TEST(Toolkit, StableOrderConflictAndTargetSelection) {
	const auto first = fixture_facts();
	auto second = first;
	auto& e = *second.mutable_events(0);
	e.mutable_id()->set_sequence(2);
	auto& end = *e.mutable_observation()->mutable_end();
	end.set_raw_ns(end.raw_ns() + 100);
	end.set_normalized_ns(end.normalized_ns() + 100);
	auto a = build_windows({first, first, second}, "lab", e.job_id());
	auto b = build_windows({second, first}, "lab", e.job_id());
	ASSERT_EQ(a.size(), 2);
	ASSERT_EQ(b.size(), 2);
	EXPECT_EQ(a.front().target().sequence(), 2);
	EXPECT_EQ(a.front().SerializeAsString(), b.front().SerializeAsString());
	EXPECT_EQ(a.back().SerializeAsString(), b.back().SerializeAsString());
	e.mutable_id()->set_sequence(1);
	EXPECT_THROW(build_windows({first, second}, "lab", e.job_id()), InvalidInput);
	EXPECT_THROW(build_windows({first}, "lab", "other"), InvalidInput);
}

TEST(Toolkit, MissingSynchronizationDoesNotEraseLocalWait) {
	auto b = fixture_facts();
	auto& e = *b.mutable_events(0);
	e.mutable_stamp()->clear_uncertainty_ns();
	e.mutable_observation()->mutable_end()->clear_uncertainty_ns();
	auto w = build_windows({b}, "lab", e.job_id());
	ASSERT_EQ(w.size(), 1);
	auto result = analyze_window(w[0].SerializeAsString(), false, {});
	EXPECT_EQ(result["status"], "PARTIAL");
	EXPECT_EQ(result["observations"][0]["duration_ns"], "84000000");
	EXPECT_TRUE(result.at("metrics").at("peer_gpu_impact_ns").is_null());
	e.mutable_observation()->mutable_end()->set_calibration_epoch(2);
	EXPECT_TRUE(build_windows({b}, "lab", e.job_id()).empty());
}

TEST(Toolkit, ExactDoesNotResealOrTrustProducer) {
	const auto batch = fixture_facts();
	SolveBudget budget;
	budget.trusted_memberships.push_back(std::string(64, 'a'));
	auto w = build_windows({batch}, "lab", batch.events(0).job_id(), {}, false, budget).at(0);
	auto result = analyze_window(w.SerializeAsString(), false, {});
	EXPECT_FALSE(result.at("provenance_verified").get<bool>());
	EXPECT_EQ(result.at("status"), "PARTIAL");
	auto copy = w;
	copy.clear_manifest();
	EXPECT_THROW(replay(copy), InvalidInput);
	copy = w;
	copy.mutable_events(0)->mutable_stamp()->set_calibration_epoch(2);
	EXPECT_THROW(replay(copy), InvalidInput);
	w.mutable_solver_policy()->set_max_events(50001);
	seal_snapshot(w, w.input_cutoff_ns());
	EXPECT_THROW(replay(w), Unsupported);
}

TEST(Toolkit, ExplicitBudgetAndCancellation) {
	auto b = fixture_facts();
	auto job = b.events(0).job_id();
	SolveBudget budget;
	budget.max_input_bytes = 64;
	EXPECT_THROW(build_windows({b}, "lab", job, {}, false, budget), Limit);
	std::stop_source stop;
	stop.request_stop();
	budget.stop = stop.get_token();
	EXPECT_THROW(build_windows({b}, "lab", job, {}, false, budget), Cancelled);
}

TEST(Toolkit, ReverseCheckRequiresMatchingSemanticEvidence) {
	auto batch = fixture_facts();
	auto* cause = batch.add_events();
	*cause = batch.events(0);
	cause->mutable_id()->set_sequence(2);
	auto w = build_windows({batch}, "lab", cause->job_id(), batch.events(0).id()).at(0);
	f::Diagnosis d;
	d.set_tenant(w.tenant());
	d.set_job_id(w.job_id());
	d.set_graph_revision(w.revision());
	*d.mutable_target() = w.target();
	auto& e = *d.add_edges();
	*e.mutable_prerequisite() = cause->id();
	*e.mutable_dependent() = w.target();
	e.set_rule("wake/1");
	e.set_relation(f::SCHED_WAKE);
	e.set_grade(f::SEMANTIC);
	*e.add_evidence_refs() = cause->id();
	*e.add_evidence_refs() = w.target();
	auto explanation = [&] {
		report::Json result = {{"observations", report::Json::array()}};
		report::explain(result, w, d, {});
		return result.at("explanations").at(0);
	};
	EXPECT_EQ(explanation().at("decision"), "dependency");
	const auto projected = report::project(w, d, w.SerializeAsString(), false);
	const auto bytes = std::stoull(projected.at("witness_bytes").get<std::string>());
	ASSERT_GT(bytes, 0u);
	SolveBudget reduced;
	reduced.max_witness_bytes = bytes - 1;
	const auto clipped = report::project(w, d, w.SerializeAsString(), false, reduced);
	EXPECT_LE(std::stoull(clipped.at("witness_bytes").get<std::string>()), reduced.max_witness_bytes);
	EXPECT_TRUE(clipped.at("explanations_truncated").get<bool>());
	EXPECT_TRUE(clipped.at("explanations").size() < projected.at("explanations").size());
	f::ImpactPath path;
	*path.add_refs()->mutable_event() = cause->id();
	*path.add_refs()->mutable_event() = w.target();
	EXPECT_EQ(attribution_path(w, d, {}).edges.size(), 1);
	EXPECT_TRUE(attribution_path(w, d, {}, &path).blockers.empty());
	e.set_grade(f::INFERRED);
	EXPECT_TRUE(attribution_path(w, d, {}).edges.empty());
	EXPECT_FALSE(attribution_path(w, d, {}, &path).blockers.empty());
	e.set_grade(f::SEMANTIC);
	e.mutable_evidence_refs(0)->set_sequence(4);
	EXPECT_TRUE(attribution_path(w, d, {}).edges.empty());
	EXPECT_EQ(explanation().at("decision"), "candidate");
	e.mutable_evidence_refs(0)->set_sequence(2);
	auto& conflict = *d.add_edges();
	conflict = e;
	conflict.set_grade(f::CONFLICT);
	EXPECT_TRUE(attribution_path(w, d, {}, &path).edges.empty());
	EXPECT_EQ(explanation().at("decision"), "disputed");
	conflict.set_relation(f::RELATION_COLLECTIVE_GATE);
	EXPECT_EQ(explanation().at("decision"), "disputed");
	EXPECT_TRUE(attribution_path(w, d, {}, &path).edges.empty());
	conflict.set_relation(e.relation());
	conflict.mutable_prerequisite()->set_sequence(7);
	EXPECT_TRUE(attribution_path(w, d, {}, &path).edges.empty());
	d.mutable_edges()->RemoveLast();
	d.mutable_coverage()->set_conflicting_ids(1);
	EXPECT_TRUE(attribution_path(w, d, {}, &path).edges.empty());
	d.mutable_coverage()->clear_conflicting_ids();
	SolveBudget limit;
	limit.max_edges = 0;
	EXPECT_TRUE(attribution_path(w, d, limit).truncated);
	path.mutable_refs(0)->set_aggregate_id("gate");
	EXPECT_FALSE(attribution_path(w, d, {}, &path).blockers.empty());
}

TEST(Toolkit, GateAndCapacityVectors) {
	std::vector<DagNode> graph{{180, {}}, {162, {}}, {0, {0, 1}}};
	auto base = critical_path(graph, 2);
	EXPECT_EQ(base.duration, 180);
	EXPECT_EQ(base.slack_ns.at(1), 18);
	EXPECT_EQ(critical_path(graph, 2, {{0, 40}}).duration, 162);
	graph[1].duration = 180;
	EXPECT_EQ(critical_path(graph, 2).critical_parents.at(2).size(), 2);
	EXPECT_EQ(critical_path(graph, 2, {{0, 40}}).duration, 180);
	graph[2].release_ns = 201;
	EXPECT_EQ(critical_path(graph, 2).duration, 201);
	std::vector<SimTask> tasks(4);
	tasks[0].duration_ns = 100;
	tasks[1].duration_ns = 162;
	tasks[2].duration_ns = 180;
	tasks[3].prerequisites = {0, 1, 2};
	auto check = [&](size_t k, uint64_t reduction, uint64_t expected) {
		tasks[3].minimum_ready = k;
		auto sim = simulate_discrete_events(tasks, {}, 3, {{2, reduction}});
		ASSERT_TRUE(sim.valid);
		EXPECT_EQ(sim.makespan_ns, expected);
	};
	check(1, 40, 100);
	check(2, 0, 162);
	check(2, 40, 140);
	tasks[3].minimum_ready = 0;
	for (size_t i = 0; i < 3; i++)
		tasks[i].resource_pool = "link";
	EXPECT_EQ(simulate_discrete_events(tasks, {{"link", 1}}, 3).makespan_ns, 442);
	EXPECT_EQ(simulate_discrete_events(tasks, {{"link", 3}}, 3).makespan_ns, 180);
	tasks[0].prerequisites = {3};
	tasks[3].minimum_ready = 1;
	EXPECT_EQ(simulate_discrete_events(tasks, {{"link", 3}}, 3).status, "causal_cycle");
}

TEST(Toolkit, IncrementalParallelGatesAgreeWithFullSolve) {
	std::vector<DagNode> graph{{0, {}}};
	size_t gate = 0;
	for (size_t step = 0; step < 32; ++step) {
		std::vector<size_t> parents;
		for (size_t rank = 0; rank < 1024; ++rank) {
			parents.push_back(graph.size());
			graph.push_back({rank == 1023 ? 180u : rank == 0 ? 162u : 100u, {gate}});
		}
		gate = graph.size();
		graph.push_back({0, std::move(parents)});
	}
	ASSERT_EQ(graph.size(), 32801);
	causality::detail::PathCache cache;
	auto check = [&](uint64_t expected) {
		auto cached = cache.refresh(graph, gate), full = critical_path(graph, gate);
		EXPECT_EQ(cached.duration, expected);
		EXPECT_EQ(cached.duration, full.duration);
		EXPECT_EQ(cached.critical, full.critical);
		EXPECT_EQ(cached.critical_parents, full.critical_parents);
		EXPECT_EQ(cached.slack_ns, full.slack_ns);
	};
	check(5760);
	graph[gate - 1].duration = 140;
	check(5742);
	graph[gate - 1].duration = 162;
	check(5742);
	EXPECT_EQ(critical_path(graph, gate).critical_parents.at(gate).size(), 2);
	graph[gate - 1].duration = 180;
	check(5760);
}
}  // namespace
}  // namespace etrace::toolkit
