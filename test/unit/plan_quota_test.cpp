#include "collector/causality/plan_quota.h"
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include "graph_worker/k8s_lease.h"

namespace etrace::collector {
namespace {
class Ledger final : public causality::LeaseHttpClient {
public:
	std::string data;
	bool conflict = false;
	causality::HttpResponse get(const std::string&) override {
		return data.empty() ? causality::HttpResponse{404, {}} : causality::HttpResponse{200, data};
	}
	causality::HttpResponse post(const std::string&, const std::string& body) override {
		if (!data.empty())
			return {409, {}};
		auto json = nlohmann::json::parse(body);
		json["metadata"]["resourceVersion"] = "42";
		data = json.dump();
		return {201, data};
	}
	causality::HttpResponse put(const std::string&, const std::string& body) override {
		if (conflict || nlohmann::json::parse(body)["metadata"]["resourceVersion"] != "42")
			return {409, {}};
		data = body;
		return {200, data};
	}
};
TEST(PlanQuota, IndependentCollectorsUseOneFencedBudget) {
	Ledger ledger;
	PlanQuota a(2, &ledger, "ns"), b(2, &ledger, "ns");
	const auto now = unix_nano(etrace::now());
	const auto until = now + 5000000000LL;
	auto token = a.reserve("tenant", "job", "a", "first", 20, now, until);
	ASSERT_GT(token, 0u);
	EXPECT_EQ(b.reserve("tenant", "job", "a", "first", 20, now, until), token);
	EXPECT_EQ(b.reserve("tenant", "job", "b", "next", 20, now, until), 0u);
	EXPECT_EQ(b.reserve("tenant", "other", "a", "next", 20, now, until), 0u);
	ledger.conflict = true;
	EXPECT_EQ(b.reserve("tenant", "other", "c", "next", 20, now, until), 0u);
	ledger.conflict = false;
	EXPECT_GT(b.reserve("tenant", "other", "c", "next", 20, now, until), token);
	EXPECT_EQ(a.reserve("tenant", "extra", "d", "over", 20, now, until), 0u);
	auto later = until + 3000000000LL;
	EXPECT_GT(b.reserve("tenant", "job", "b", "second", 20, later, later + 5000000000LL), token);
}
TEST(PlanQuota, LocalLimitsScaleAndRejectStaleOrOverlongLeases) {
	PlanQuota quota(16);
	EXPECT_FALSE(quota.reserve("tenant", "job", "a", "expired", 100, 100, 100));
	EXPECT_FALSE(quota.reserve("tenant", "job", "a", "long", 100, 100, 301000000000LL));
	for (int i = 0; i < 5; ++i) {
		auto id = std::to_string(i);
		EXPECT_EQ(quota.reserve("tenant", "job", id, id, 100, 100, 1000) > 0, i < 4);
	}
}
}  // namespace
}  // namespace etrace::collector
