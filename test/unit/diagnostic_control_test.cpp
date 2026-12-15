#include <gtest/gtest.h>
#include <nlohmann/json.hpp>

#include "agent/policy/control_loop.h"
#include "graph_worker/k8s_lease.h"
#include "query/calibration.h"

namespace etrace {
namespace {

class LeaseApi final : public causality::LeaseHttpClient {
public:
	nlohmann::json lease;
	causality::HttpResponse get(const std::string&) override {
		if (lease.is_null())
			return {404, {}};
		return {200, lease.dump()};
	}
	causality::HttpResponse post(const std::string&, const std::string& body) override {
		lease = nlohmann::json::parse(body);
		lease["metadata"]["resourceVersion"] = "1";
		return {201, lease.dump()};
	}
	causality::HttpResponse put(const std::string&, const std::string& body) override {
		auto next = nlohmann::json::parse(body);
		if (next["metadata"]["resourceVersion"] != lease["metadata"]["resourceVersion"])
			return {409, {}};
		lease = std::move(next);
		return {200, lease.dump()};
	}
};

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
