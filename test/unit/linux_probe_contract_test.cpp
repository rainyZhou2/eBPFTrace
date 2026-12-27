#include <gtest/gtest.h>

#include <algorithm>

#include "agent/policy/capture.h"
#include "agent/source/linux/source.h"
#include "analysis/probe_plan.h"
#include "causality/engine.h"
#include "collector/causality/capture.h"

namespace etrace::causality {
namespace {
v1::Event snapshot(std::string host = "node") {
	agent::linux_source::Source source(0);
	const auto caps = source.capabilities();
	v1::Event e;
	e.set_host_id(host);
	e.set_provider(caps.provider);
	for (auto c : caps.sources) {
		c.clear_unavailable_reason();
		c.set_active(c.name() == "sched_base");
		c.set_configurable(!c.active());
		*e.mutable_capabilities()->add_sources() = std::move(c);
	}
	return e;
}

TEST(LinuxProbeContract, EnforcesMeasuredProfileAndRejectsStaleOrUnknownCost) {
	v1::Event e;
	e.set_host_id("h");
	e.set_provider("etrace-linux");
	auto* caps = e.mutable_capabilities();
	auto& profile = *caps->mutable_profile();
	profile.set_job_id("training");
	profile.set_workload("step");
	profile.set_kernel("kernel");
	profile.set_version("v1");
	auto& allowance = *profile.mutable_allowance();
	allowance.set_user_cpu_ppm(100);
	allowance.set_bpf_cpu_ppm(0);
	allowance.set_rss_bytes(1);
	allowance.set_map_bytes(1);
	allowance.set_export_bytes_per_second(100);
	allowance.set_queue_ppm(1);
	allowance.set_latency_ns(100);
	for (auto name : {"expensive", "cheap"}) {
		auto& source = *caps->add_sources();
		source.set_name(name);
		source.set_version("1");
		source.add_resolves("missing");
		source.set_estimated_events_per_second(source.name() == "cheap" ? 300 : 10);
		source.set_configurable(true);
		auto& estimate = *profile.add_sources();
		estimate.set_name(name);
		estimate.set_version("1");
		*estimate.mutable_cost() = allowance;
		if (source.name() == "expensive")
			estimate.mutable_cost()->set_bpf_cpu_ppm(1);
	}
	auto plan = plan_probes(e, {"missing"}, 1000, 8, 30);
	ASSERT_EQ(plan.sources_size(), 1);
	EXPECT_EQ(plan.sources(0), "cheap");
	EXPECT_EQ(plan.incremental_cost().rss_bytes(), 1u);
	EXPECT_TRUE(authorized_plan(plan, e, 1000, 8, 15));
	auto* estimate = profile.mutable_sources(1);
	estimate->mutable_cost()->clear_user_cpu_ppm();
	EXPECT_FALSE(authorized_plan(plan, e, 1000, 8, 15));
	EXPECT_TRUE(plan_probes(e, {"missing"}, 1000, 8, 30).sources().empty());
	*estimate->mutable_cost() = allowance;
	estimate->set_gap("missing");
	estimate->set_attempts(30);
	EXPECT_TRUE(plan_probes(e, {"missing"}, 1000, 8, 30).sources().empty());
	estimate->set_resolved(21);
	EXPECT_FALSE(plan_probes(e, {"missing"}, 1000, 8, 30).sources().empty());
}

TEST(LinuxProbeContract, SelectsHighValueBundleAndBindsRuntimeInventory) {
	v1::Event e;
	e.set_provider("etrace-linux");
	e.set_host_id("host");
	auto add = [&](const char* name, const char* gap, int cost) {
		auto* c = e.mutable_capabilities()->add_sources();
		c->set_name(name);
		c->set_configurable(true);
		c->set_version("1");
		c->add_resolves(gap);
		c->set_estimated_events_per_second(cost);
		return c;
	};
	add("block_io", "missing_bio_binding", 600);
	add("sched_detail", "scheduler", 400);
	add("cgroup_quota", "missing_runqueue_quota", 300)->add_prerequisites("sched_detail");
	auto plan = plan_probes(e, {"missing_runqueue_quota", "missing_bio_binding"}, 1000, 8, 30);
	ASSERT_EQ(plan.sources_size(), 2);
	EXPECT_EQ(plan.sources(0), "sched_detail");
	EXPECT_EQ(plan.sources(1), "cgroup_quota");
	EXPECT_EQ(plan.estimated_events_per_second(), 700u);
	EXPECT_EQ(plan.inputs_digest().size(), 64u);
	EXPECT_FALSE(plan.decision_reasons().empty());
	EXPECT_TRUE(authorized_plan(plan, e, 1000, 8, 10));
	e.mutable_capabilities()->mutable_sources(2)->set_version("2");
	EXPECT_FALSE(authorized_plan(plan, e, 1000, 8, 10));
}

TEST(LinuxProbeContract, ResolvesOnlyAnIdentifiedFamily) {
	auto event = snapshot();
	for (auto [gap, family] : {std::pair{"missing_mutex_release", "pthread_lock"},
	                           {"missing_rwlock_release", "pthread_rwlock"},
	                           {"missing_spin_release", "pthread_spin"}}) {
		auto plan = plan_probes(event, {gap}, 1000, 8, 30);
		ASSERT_EQ(plan.sources_size(), 1) << gap;
		EXPECT_EQ(plan.sources(0), family);
	}
	EXPECT_TRUE(plan_probes(event, {"missing_lock_release"}, 1000, 8, 30).sources().empty());
	for (auto& c : *event.mutable_capabilities()->mutable_sources()) {
		if (c.name().starts_with("pthread_")) {
			c.clear_resolves();
			c.add_resolves("missing_lock_release");
			c.add_resolves("unverified_resource_lifetime");
		}
	}
	EXPECT_TRUE(plan_probes(event, {"missing_lock_release"}, 1000, 8, 30).sources().empty());
	for (auto& c : *event.mutable_capabilities()->mutable_sources())
		c.set_configurable(c.name() == "pthread_cond");
	EXPECT_TRUE(plan_probes(event, {"missing_lock_release", "unverified_resource_lifetime"}, 1000, 8, 30)
	                    .sources()
	                    .empty());
}

TEST(LinuxProbeContract, ManualSourcesDoNotClaimUnobservableGaps) {
	auto e = snapshot();
	for (const auto& c : e.capabilities().sources()) {
		if (c.name() == "vm_numa" || c.name() == "vm_compaction" || c.name() == "irq_activity" ||
		    c.name() == "vm_memcg" || c.name() == "vm_fault" || c.name() == "pthread_cond") {
			EXPECT_TRUE(c.configurable());
			EXPECT_TRUE(c.resolves().empty()) << c.name();
		}
	}
}

TEST(LinuxProbeContract, NeverSubstitutesAChangedLocalPlan) {
	auto e = snapshot();
	auto plan = plan_probes(e, {"missing_mutex_release"}, 1000, 8, 30);
	ASSERT_EQ(plan.sources_size(), 1);
	EXPECT_TRUE(authorized_plan(plan, e, 1000, 8, 10));
	EXPECT_FALSE(authorized_plan(plan, e, 500, 8, 10));
	EXPECT_FALSE(authorized_plan(plan, e, 1000, 8, 0));
	auto original = plan;
	for (auto& c : *e.mutable_capabilities()->mutable_sources())
		if (c.name() == "pthread_spin")
			c.set_version("core/2;spin-acquire-only");
	EXPECT_TRUE(plan_probes(e, {"missing_spin_release"}, 1000, 8, 10).sources().empty());
	plan.set_sources(0, "pthread_rwlock");
	EXPECT_FALSE(authorized_plan(plan, e, 1000, 8, 10));
	for (auto& c : *e.mutable_capabilities()->mutable_sources())
		if (c.name() == "pthread_lock")
			c.set_configurable(false);
	EXPECT_FALSE(authorized_plan(original, e, 1000, 8, 10));
}

void stamp(v1::ClockStamp* s, int t) {
	s->set_domain("monotonic");
	s->set_raw_ns(t);
	s->set_normalized_ns(t);
	s->set_calibration_epoch(1);
	s->set_uncertainty_ns(0);
}

TEST(LinuxProbeContract, WaitEvidenceControlsOnlyRelevantSources) {
	v1::WindowInput input;
	input.set_tenant("t");
	input.set_job_id("j");
	input.set_begin_ns(1);
	input.set_end_ns(100);
	input.set_revision(1);
	auto& cap = *input.add_events();
	cap = snapshot();
	cap.set_job_id("j");
	cap.set_schema_version(1);
	cap.mutable_id()->set_source_instance("cap");
	cap.mutable_id()->set_sequence(1);
	stamp(cap.mutable_stamp(), 10);
	auto& e = *input.add_events();
	e.set_host_id("node");
	e.set_provider("etrace-linux");
	e.set_schema_version(1);
	e.set_job_id("j");
	e.mutable_id()->set_sequence(1);
	e.mutable_id()->set_source_instance("wait");
	stamp(e.mutable_stamp(), 20);
	e.mutable_wait()->set_wait_id("op");
	e.mutable_wait()->set_mode(v1::OPAQUE);
	e.mutable_wait()->set_outcome(v1::SATISFIED);
	stamp(e.mutable_wait()->mutable_end(), 30);
	*input.mutable_target() = e.id();
	auto* r = e.add_resources();
	r->set_kind("tcp_wait_data");
	r->set_scope("node");
	r->set_opaque_id("op");
	r->set_generation(20);
	auto tcp = solve(input);
	EXPECT_TRUE(std::ranges::equal(tcp.suggested_probe_plan().sources(), std::vector<std::string>{"tcp_socket"}));
	r->set_kind("bio");
	auto io = solve(input);
	EXPECT_TRUE(std::ranges::equal(io.suggested_probe_plan().sources(),
	                               std::vector<std::string>{"block_io", "bio_wait"}));
	for (auto& c : *cap.mutable_capabilities()->mutable_sources()) {
		if (c.name() == "bio_wait")
			c.set_active(true);
	}
	io = solve(input);
	EXPECT_TRUE(std::ranges::equal(io.suggested_probe_plan().sources(), std::vector<std::string>{"block_io"}));
}

TEST(LinuxProbeContract, LockDiagnosisControlsOnlyTheAssignedFamilyAndFollowup) {
	v1::WindowInput input;
	input.set_tenant("t");
	input.set_job_id("j");
	input.set_begin_ns(1);
	input.set_end_ns(100);
	input.set_revision(1);
	auto& cap = *input.add_events();
	cap = snapshot();
	cap.set_job_id("j");
	cap.set_schema_version(1);
	cap.mutable_id()->set_source_instance("cap");
	cap.mutable_id()->set_sequence(1);
	stamp(cap.mutable_stamp(), 10);
	auto& e = *input.add_events();
	e.set_host_id("node");
	e.set_provider("etrace-linux");
	e.set_schema_version(1);
	e.set_job_id("j");
	e.mutable_id()->set_sequence(1);
	e.mutable_id()->set_source_instance("agent-pthread_lock");
	stamp(e.mutable_stamp(), 20);

	auto* lock = e.add_resources();
	lock->set_kind("lock");
	lock->set_opaque_id("abc");
	lock->set_scope("node");
	lock->set_generation(1);
	e.mutable_synchronization()->set_action(v1::Synchronization::ACQUIRE);
	e.mutable_synchronization()->set_matched_operation("missing");
	e.mutable_synchronization()->set_outcome(v1::SATISFIED);
	*input.mutable_target() = e.id();
	auto out = solve(input);
	ASSERT_TRUE(out.has_suggested_probe_plan()) << out.DebugString();
	v1::PlanAssignment job;
	job.set_diagnosis_id(std::string(64, 'a'));
	job.set_revision(1);
	job.set_expires_ns(300);
	*job.mutable_plan() = out.suggested_probe_plan();
	const auto plan = authorized_plan(job.plan(), cap, 1000, 8, 1);
	ASSERT_TRUE(plan);
	EXPECT_EQ(plan->ttl_seconds(), 1u);
	struct Applied : IEventSource {
		ProbePolicy applied;
		CapabilitySet capabilities() const override { return {}; }
		Status start(const SourceConfig&, IEventSink&) override { return Status::Ok(); }
		Status reconfigure(const ProbePolicy& p) override {
			applied = p;
			return Status::Ok();
		}
		void stop() noexcept override {}
	} source;
	agent::policy::ControlLoop loop;
	loop.register_source("linux", &source);
	auto action = loop.apply_plan(std::chrono::steady_clock::now(), *plan, {});
	EXPECT_EQ(action.active_sources, std::vector<std::string>{"pthread_lock"});
	EXPECT_EQ(source.applied.enabled_sources, action.active_sources);
	EXPECT_EQ(source.applied.ttl_seconds, 1u);
	agent::policy::Capture capture(0, 0, true);
	capture.arm(job, 100, loop.history());
	v1::FactBatch batch;
	auto& next = *batch.add_events();
	next = e;
	next.mutable_id()->set_sequence(2);
	stamp(next.mutable_stamp(), 110);
	stamp(next.mutable_wait()->mutable_end(), 120);
	ASSERT_TRUE(capture.detect(batch, loop.history(), 130));
	auto child = collector::capture_request(batch, &job, 130);
	ASSERT_TRUE(child);
	EXPECT_EQ(child->parent_revision(), job.revision());
	EXPECT_EQ(child->parent_id(), job.diagnosis_id());
	EXPECT_EQ(child->target().source_instance(), e.id().source_instance());
	EXPECT_EQ(child->target().sequence(), 2u);
	auto* mode = e.add_resources();
	mode->set_kind("lock_mode");
	mode->set_opaque_id("spin");
	mode->set_scope("node");
	EXPECT_FALSE(solve(input).has_suggested_probe_plan());
	e.mutable_resources()->RemoveLast();
	auto* wait = e.mutable_wait();
	wait->set_wait_id("missing");
	wait->set_outcome(v1::SATISFIED);
	wait->set_mode(v1::ALL);
	wait->set_completion_relation(v1::LOCK_RELEASE);
	stamp(wait->mutable_end(), 30);
	*wait->add_prerequisites() = *lock;
	auto retry = solve(input);
	EXPECT_EQ(retry.suggested_probe_plan().sources_size(), 1);
	EXPECT_TRUE(std::ranges::equal(retry.suggested_probe_plan().sources(), action.active_sources));
	wait->clear_prerequisites();
	wait->clear_completion_relation();
	wait->set_mode(v1::OPAQUE);
	e.clear_resources();
	EXPECT_FALSE(solve(input).has_suggested_probe_plan());
}

TEST(LinuxProbeContract, RunnablePlacementGapStaysOnItsHost) {
	v1::WindowInput input;
	input.set_tenant("t");
	input.set_job_id("j");
	input.set_begin_ns(1);
	input.set_end_ns(100);
	input.set_revision(1);
	auto add = [&](v1::Event e, std::string name, int at) -> v1::Event& {
		e.mutable_id()->set_source_instance(name);
		e.mutable_id()->set_sequence(1);
		e.set_job_id("j");
		e.set_schema_version(1);
		stamp(e.mutable_stamp(), at);
		auto* row = input.add_events();
		*row = std::move(e);
		return *row;
	};
	add(snapshot("a"), "cap-a", 10);
	add(snapshot("b"), "cap-b", 10);
	auto& other = add({}, "other", 15);
	other.set_host_id("b");
	other.set_provider("etrace-linux");
	stamp(other.mutable_execution()->mutable_end(), 20);
	other.mutable_execution()->set_kind(v1::RESOURCE_SERVICE);
	auto& e = add({}, "runnable", 30);
	e.set_host_id("a");
	e.set_provider("etrace-linux");
	stamp(e.mutable_execution()->mutable_end(), 40);
	e.mutable_execution()->set_kind(v1::CPU_RUNNABLE);
	auto* edge = e.add_dependencies();
	edge->set_relation(v1::OBSERVED_ASSOCIATION);
	*edge->mutable_prerequisite() = other.id();
	*input.mutable_target() = e.id();
	auto out = solve(input);
	ASSERT_EQ(out.probe_plans_size(), 1);
	ASSERT_EQ(out.probe_plans(0).sources_size(), 1);
	bool found = false;
	for (const auto& p : out.probe_plans()) {
		for (const auto& name : p.sources()) {
			if (name == "sched_detail") {
				EXPECT_EQ(p.host(), "a");
				EXPECT_EQ(p.capability_evidence().source_instance(), "cap-a");
				found = true;
			}
		}
	}
	EXPECT_TRUE(found) << out.DebugString();
	auto* cg = e.add_resources();
	cg->set_kind("cgroup_cpu");
	cg->set_partial(true);
	cg->set_opaque_id("1");
	cg->set_scope("a");
	auto quota = solve(input);
	EXPECT_TRUE(std::ranges::equal(quota.suggested_probe_plan().sources(),
	                               std::vector<std::string>{"sched_detail", "cgroup_quota"}));
	for (auto& cap : *input.mutable_events(0)->mutable_capabilities()->mutable_sources()) {
		if (cap.name() == "sched_detail")
			cap.set_configurable(false);
	}
	EXPECT_FALSE(solve(input).has_suggested_probe_plan());
}
}  // namespace
}  // namespace etrace::causality
