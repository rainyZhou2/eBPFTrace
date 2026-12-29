#include <gtest/gtest.h>
#include <array>
#include <nlohmann/json.hpp>

#include "agent/policy/control_loop.h"
#include "agent/source/linux/source.h"
#include "graph_worker/k8s_lease.h"
#include "platform/error.h"
#include "query/calibration.h"

namespace etrace {
namespace {

class LeaseApi final : public causality::LeaseHttpClient {
public:
	nlohmann::json lease;
	bool missing_identity = false, lost_ack = false;
	unsigned writes = 0;
	causality::HttpResponse get(const std::string&) override {
		if (lease.is_null())
			return {404, {}};
		return {200, lease.dump()};
	}
	causality::HttpResponse post(const std::string&, const std::string& body) override {
		lease = nlohmann::json::parse(body);
		lease["metadata"]["resourceVersion"] = "1";
		if (!missing_identity)
			lease["metadata"]["uid"] = "uid-1";
		return {201, lease.dump()};
	}
	causality::HttpResponse put(const std::string&, const std::string& body) override {
		auto next = nlohmann::json::parse(body);
		if (next["metadata"]["resourceVersion"] != lease["metadata"]["resourceVersion"])
			return {409, {}};
		next["metadata"]["resourceVersion"] = std::to_string(++writes + 1);
		lease = std::move(next);
		if (lost_ack)
			return {0, {}};
		return {200, lease.dump()};
	}
};

TEST(WorkerLease, RecreatedObjectCannotBeMutatedByOldHolder) {
	LeaseApi api;
	causality::K8sLeaseCoordinator coordinator(api, "tenant");
	auto old = coordinator.acquire("window", "worker", 10s);
	ASSERT_TRUE(old);
	api.lease["metadata"]["uid"] = "uid-2";
	EXPECT_FALSE(coordinator.valid(*old));
	EXPECT_FALSE(coordinator.renew(*old, 10s));
	EXPECT_FALSE(coordinator.commit(*old, {1, 100, std::string(64, 'a')}));
	coordinator.release(*old);
	EXPECT_EQ(api.writes, 0u);
}

TEST(WorkerLease, RequiresServerIdentityAndVersionBeforeWrites) {
	LeaseApi api;
	causality::K8sLeaseCoordinator coordinator(api, "tenant");
	api.missing_identity = true;
	EXPECT_FALSE(coordinator.acquire("window", "worker", 10s));
	api.lease = nullptr;
	api.missing_identity = false;
	auto lease = coordinator.acquire("window", "worker", 1500ms);
	ASSERT_TRUE(lease);
	EXPECT_EQ(api.lease["spec"]["leaseDurationSeconds"], 2);
	api.lease["metadata"].erase("resourceVersion");
	EXPECT_FALSE(coordinator.renew(*lease, 10s));
	coordinator.release(*lease);
	EXPECT_EQ(api.writes, 0u);
}

TEST(WorkerLease, MalformedActiveLeaseCannotBeTreatedAsExpired) {
	LeaseApi api;
	causality::K8sLeaseCoordinator coordinator(api, "tenant");
	ASSERT_TRUE(coordinator.acquire("window", "worker", 10s));
	api.lease["spec"]["leaseDurationSeconds"] = 0;
	EXPECT_FALSE(coordinator.acquire("window", "other", 10s));
	EXPECT_EQ(api.writes, 0u);
}

TEST(WorkerLease, ReadsBackCommittedPublicationOnLostCasReply) {
	LeaseApi api;
	causality::K8sLeaseCoordinator coordinator(api, "tenant");
	auto lease = coordinator.acquire("window", "worker", 10s);
	ASSERT_TRUE(lease);
	api.lost_ack = true;
	ASSERT_TRUE(coordinator.commit(*lease, {1, 250, std::string(64, 'a')}));
	EXPECT_FALSE(coordinator.commit(*lease, {1, 251, std::string(64, 'a')}));
	EXPECT_EQ(api.writes, 1u);
}

TEST(WorkerLease, LocalAndClusterUseSamePublicationRules) {
	causality::LocalLeaseCoordinator local;
	LeaseApi api;
	causality::K8sLeaseCoordinator cluster(api, "tenant");
	for (causality::LeaseCoordinator* coordinator : std::array<causality::LeaseCoordinator*, 2>{&local, &cluster}) {
		auto lease = coordinator->acquire("window", "worker", 10s);
		ASSERT_TRUE(lease);
		const std::string digest(64, 'a');
		EXPECT_FALSE(coordinator->commit(*lease, {1, 100, std::string(64, 'z')}));
		EXPECT_FALSE(coordinator->commit(*lease, {1, 0, digest}));
		ASSERT_TRUE(coordinator->commit(*lease, {1, 100, digest}));
		EXPECT_FALSE(coordinator->commit(*lease, {2, 99, digest}));
		EXPECT_FALSE(coordinator->commit(*lease, {3, 200, digest}));
		EXPECT_TRUE(coordinator->commit(*lease, {2, 101, digest}));
	}
}

TEST(WorkerLease, UsesMicroTimeAndRejectsStaleRenewal) {
	LeaseApi http;
	causality::K8sLeaseCoordinator coord(http, "test");
	const auto first = coord.acquire("key", "first", 10s);
	ASSERT_TRUE(first);
	const auto value = http.lease["spec"]["renewTime"].get<std::string>();
	EXPECT_TRUE(parse_rfc3339(value).has_value());
	EXPECT_EQ(value.size(), 27u);
	EXPECT_FALSE(coord.acquire("key", "first", 10s));
	EXPECT_FALSE(coord.acquire("key", "second", 10s));
	http.lease["spec"]["renewTime"] = "2020-01-01T00:00:00.000000Z";
	EXPECT_FALSE(coord.valid(*first));
	EXPECT_FALSE(coord.renew(*first, 10s));
	auto second = coord.acquire("key", "second", 10s);
	ASSERT_TRUE(second);
	EXPECT_GT(second->fencing_token, first->fencing_token);
	coord.release(*first);
	EXPECT_TRUE(coord.valid(*second));
}

TEST(WorkerLease, RecoversImmutablePublicationAfterCrashBeforeStorage) {
	LeaseApi api;
	causality::K8sLeaseCoordinator c(api, "tenant");
	auto lease = c.acquire("job", "first", 10s);
	ASSERT_TRUE(lease);
	causality::Publication accepted{3, 250, std::string(64, 'a')};
	ASSERT_TRUE(c.commit(*lease, accepted));
	api.lease["spec"]["renewTime"] = "2020-01-01T00:00:00.000000Z";
	auto next = c.acquire("job", "next", 10s);
	ASSERT_TRUE(next);
	EXPECT_EQ(next->committed.revision, 3u);
	EXPECT_EQ(next->committed.cutoff, 250);
	EXPECT_FALSE(c.commit(*lease, accepted));
	EXPECT_TRUE(c.commit(*next, accepted));
	accepted.digest = std::string(64, 'c');
	EXPECT_FALSE(c.commit(*next, accepted));
}

TEST(ReplayCalibration, RequiresMatchingMeasuredBaselineAndIntervention) {
	const std::string id(64, 'a');
	causality::v1::WindowInput input;
	input.set_revision(2);
	input.set_tenant("tenant");
	input.set_job_id("job");
	input.set_end_ns(200);
	auto& e = *input.add_events();
	e.set_schema_version(1);
	e.set_job_id("job");
	e.set_provider("test");
	e.set_host_id("host");
	e.mutable_id()->set_source_instance("test");
	e.mutable_id()->set_sequence(1);
	auto* stream = e.add_resources();
	stream->set_kind("cuda_stream");
	stream->set_opaque_id("s");
	stream->set_scope("gpu");
	stream->set_generation(1);
	auto* op = e.mutable_activity();
	op->set_activity_kind("kernel");
	op->set_stream_sequence(1);
	op->set_predecessors_complete(true);
	auto stamp = [](auto* time, uint64_t ns) {
		time->set_domain("monotonic");
		time->set_raw_ns(ns);
		time->set_normalized_ns(ns);
		time->set_uncertainty_ns(0);
		time->set_calibration_epoch(1);
	};
	stamp(e.mutable_stamp(), 10);
	stamp(op->mutable_end(), 110);
	*input.mutable_target() = e.id();
	query::Calibration cal{id, 2, 100, 75, "test", 1, 25};
	EXPECT_NO_THROW(cal.validate());
	EXPECT_TRUE(query::calibrated_model(input, id, {cal}).calibrated);
	cal.observed_scenario_ns = 50;
	EXPECT_FALSE(query::calibrated_model(input, id, {cal}).calibrated);
	cal.observed_scenario_ns = 75;
	cal.revision = 1;
	EXPECT_FALSE(query::calibrated_model(input, id, {cal}).calibrated);
	cal.revision = 2;
	cal.observed_baseline_ns = 150;
	cal.observed_scenario_ns = 125;
	EXPECT_FALSE(query::calibrated_model(input, id, {cal}).calibrated);
}

TEST(ProbeBudget, RuntimeCostRequiresEveryProgramToKeepItsIdentityAndCounters) {
	using agent::linux_source::ProgramTimings;
	ProgramTimings first{1000, {{11, {10, 20}}, {14, {30, 60}}}};
	auto last = first;
	EXPECT_FALSE(last.cpu_ppm(first));
	last.sample_ns += 100;
	last.programs.at(11).runs++;
	last.programs.at(11).runtime_ns += 2;
	last.programs.at(14).runs++;
	last.programs.at(14).runtime_ns += 4;
	EXPECT_EQ(last.cpu_ppm(first), 60000u);
	auto wrong = last;
	wrong.programs.erase(11);
	EXPECT_FALSE(wrong.cpu_ppm(first));
	wrong.programs.emplace(12, last.programs.at(11));
	EXPECT_FALSE(wrong.cpu_ppm(first));
	last.programs.at(14).runs = 0;
	EXPECT_FALSE(last.cpu_ppm(first));
	last.programs.at(14).runs = 35;
	last.programs.at(14).runtime_ns = 10;
	EXPECT_FALSE(last.cpu_ppm(first));
}

TEST(ProbeBudget, MissingRuntimeCannotAuthorizeExtraProbes) {
	agent::policy::CaiTelemetry sample;
	EXPECT_TRUE(sample.allows_expansion());
	sample.require_bpf_measurement = true;
	EXPECT_FALSE(sample.allows_expansion());
	EXPECT_TRUE(sample.healthy());
	sample.bpf_runtime_known = true;
	EXPECT_TRUE(sample.allows_expansion());
	sample.bpf_cpu_ratio = .11;
	EXPECT_FALSE(sample.allows_expansion());
	using agent::linux_source::Usage;
	Usage before{.bpf_runtime_ns = 100, .sample_ns = 1000, .bpf_runtime_known = true};
	auto current = before;
	EXPECT_FALSE(current.runtime_ratio(before));
	current.sample_ns += 100;
	current.bpf_runtime_ns += 5;
	ASSERT_TRUE(current.runtime_ratio(before));
	EXPECT_DOUBLE_EQ(*current.runtime_ratio(before), .05);
	current.bpf_runtime_ns = 90;
	EXPECT_FALSE(current.runtime_ratio(before));
	current.bpf_runtime_ns = 110;
	before.bpf_runtime_known = false;
	EXPECT_FALSE(current.runtime_ratio(before));
}

class ProbeSource final : public causality::IEventSource {
public:
	std::vector<causality::ProbePolicy> attempts;
	std::vector<std::string> enabled;
	int failures = 0;
	causality::CapabilitySet capabilities() const override { return {}; }
	causality::Status start(const causality::SourceConfig&, causality::IEventSink&) override {
		return causality::Status::Ok();
	}
	causality::Status reconfigure(const causality::ProbePolicy& p) override {
		attempts.push_back(p);
		if (failures > 0) {
			--failures;
			return causality::Status::Unavailable("probe rejected");
		}
		enabled = p.enabled_sources;
		return causality::Status::Ok();
	}
	void stop() noexcept override {}
};

TEST(ProbeBudget, PartialAttachRollsBackWithNewEpochAndAllowsRecovery) {
	using namespace agent::policy;
	ProbeSource first, second;
	ControlLoop loop({.cooldown = 1s});
	loop.register_source("a", &first);
	loop.register_source("b", &second);
	auto now = std::chrono::steady_clock::now();
	causality::v1::ProbePlan plan;
	plan.add_sources("futex_sync");
	plan.set_ttl_seconds(2);
	plan.set_estimated_events_per_second(400);
	second.failures = 1;
	EXPECT_THROW(loop.apply_plan(now, plan, {}), Error);
	EXPECT_NE(loop.state(), CaiState::targeted);
	ASSERT_EQ(first.attempts.size(), 2u);
	EXPECT_GT(first.attempts.back().policy_epoch, first.attempts.front().policy_epoch);
	EXPECT_TRUE(first.enabled.empty());
	loop.step(now + 2s, {});
	ASSERT_TRUE(loop.apply_plan(now + 2s, plan, {}).probes_changed);
	first.failures = 1;
	EXPECT_THROW(loop.kill(now + 3s), Error);
	EXPECT_TRUE(second.enabled.empty());
	EXPECT_TRUE(first.enabled.empty());
	EXPECT_NE(loop.state(), CaiState::targeted);
}

TEST(ProbeBudget, PersistentDetachFailureIsBoundedAndReported) {
	using namespace agent::policy;
	ProbeSource source;
	ControlLoop loop;
	loop.register_source("linux", &source);
	auto now = std::chrono::steady_clock::now();
	causality::v1::ProbePlan plan;
	plan.add_sources("futex_sync");
	plan.set_ttl_seconds(2);
	ASSERT_TRUE(loop.apply_plan(now, plan, {}).probes_changed);
	source.failures = 50;
	EXPECT_THROW(loop.step(now + 1s, {.queue_saturation = 1}), Error);
	EXPECT_EQ(loop.state(), CaiState::degraded);
	EXPECT_LE(source.attempts.size(), 4u);
	EXPECT_FALSE(loop.apply_plan(now + 1s, plan, {}).probes_changed);
	EXPECT_EQ(source.attempts.front().ttl_seconds, 2u);
}

TEST(ProbeBudget, MeasurementLossRetractsTargetedOnly) {
	using namespace agent::policy;
	CaiController cai;
	causality::v1::ProbePlan plan;
	plan.add_sources("futex_sync");
	plan.set_ttl_seconds(2);
	auto t = std::chrono::steady_clock::now();
	CaiTelemetry sample;
	sample.require_bpf_measurement = true;
	EXPECT_EQ(cai.tick(t, sample).state, CaiState::baseline);
	EXPECT_FALSE(cai.trigger(t, plan, sample).probes_changed);
	sample.bpf_runtime_known = true;
	ASSERT_TRUE(cai.trigger(t, plan, sample).probes_changed);
	sample.bpf_runtime_known = false;
	EXPECT_TRUE(cai.tick(t + 1s, sample).probes_changed);
	EXPECT_EQ(cai.state(), CaiState::degraded);
}

TEST(ProbeBudget, TtlIsAHardLimitEvenDuringDwell) {
	agent::policy::CaiController cai;
	causality::v1::ProbePlan plan;
	plan.add_sources("futex_sync");
	plan.set_estimated_events_per_second(200);
	plan.set_ttl_seconds(1);
	auto t = std::chrono::steady_clock::now();
	EXPECT_TRUE(cai.trigger(t, plan, {}).probes_changed);
	auto expired = cai.tick(t + 1s, {});
	EXPECT_TRUE(expired.probes_changed);
	EXPECT_TRUE(expired.active_sources.empty());
}
}  // namespace
}  // namespace etrace
