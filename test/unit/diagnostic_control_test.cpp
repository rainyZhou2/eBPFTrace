#include <gtest/gtest.h>
#include <nlohmann/json.hpp>

#include "agent/policy/control_loop.h"
#include "graph_worker/k8s_lease.h"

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
