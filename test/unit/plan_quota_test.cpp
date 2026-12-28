#include "collector/causality/plan_quota.h"
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include "analysis/probe_plan.h"
#include "graph_worker/k8s_lease.h"
#include "platform/digest.h"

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
TEST(PlanQuota, SmallTtlRotatesAcrossRevisionsWithoutExtendingDeadlines) {
	const std::vector<std::string> hosts{"late", "healthy", "critical", "another", "last"};
	constexpr int64_t start = 1000000000;
	for (uint64_t revision = 1; revision <= hosts.size(); ++revision) {
		for (size_t i = 0; i < hosts.size(); ++i) {
			causality::v1::PlanAssignment plan;
			plan.set_issued_ns(start);
			plan.set_revision(revision);
			plan.set_expires_ns(start + 8000000000LL);
			plan.mutable_plan()->set_host(hosts[i]);
			EXPECT_EQ(PlanQuota::schedule(plan, hosts, hosts.size(), start), i == revision - 1);
			EXPECT_EQ(plan.expires_ns(), start + 8000000000LL);
		}
	}
}

TEST(PlanQuota, GrantsSurviveHandoffAndPrioritizeUnservedPeers) {
	Ledger ledger;
	PlanQuota first(2, &ledger, "ns"), next(2, &ledger, "ns");
	const auto issued = unix_nano(etrace::now());
	auto attempt = [&](PlanQuota& quota, std::string host, int64_t at) {
		causality::v1::PlanAssignment assignment;
		assignment.set_issued_ns(at);
		assignment.set_revision(1);
		assignment.set_expires_ns(at + 8000000000LL);
		assignment.mutable_plan()->set_host(host);
		int64_t start = 0;
		return quota.reserve_plan("tenant", "job", host, assignment, {"a", "b"}, 2, at, start);
	};
	auto token = attempt(first, "a", issued);
	ASSERT_NE(token, 0u);
	EXPECT_EQ(token, attempt(next, "a", issued));
	EXPECT_EQ(attempt(next, "a", issued + 11000000000LL), 0u);
	EXPECT_GT(attempt(next, "b", issued + 11000000000LL), token);
}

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

TEST(PlanQuota, DistributedRevocationCannotRegrantAStaleResponse) {
	Ledger ledger;
	PlanQuota a(2, &ledger, "ns"), b(2, &ledger, "ns");
	const int64_t now = 1000000000LL;
	const auto deadline = now + 15000000000LL;
	int64_t start = 0;
	auto fence = a.reserve("tenant", "job", "node", "plan", 3, now, deadline, &start);
	ASSERT_GT(fence, 0u);
	EXPECT_EQ(start, now);
	EXPECT_EQ(b.reserve("tenant", "job", "node", "plan", 3, now + 1, deadline, &start), fence);
	EXPECT_EQ(start, now);
	const auto ref = causality::fenced_plan_id(sha256_hex("plan"), fence * 2);
	EXPECT_FALSE(b.revoke("tenant", "job", "node", std::string(64, 'a'), now + 2));
	EXPECT_EQ(a.reserve("tenant", "job", "node", "plan", 3, now + 2, deadline), fence);
	auto epoch = b.revoke("tenant", "job", "node", ref, now + 2);
	EXPECT_GT(epoch, fence * 2);
	EXPECT_FALSE(a.reserve("tenant", "job", "node", "plan", 3, now + 3, deadline));
	const auto next = deadline + 3000000000LL;
	auto successor = a.reserve("tenant", "job", "node", "new", 3, next, next + 1000);
	EXPECT_GT(2 * successor, epoch);
	EXPECT_FALSE(b.revoke("tenant", "job", "node", ref, next + 1));
	EXPECT_EQ(b.reserve("tenant", "job", "node", "new", 3, next + 2, next + 1000), successor);
}

TEST(PlanQuota, RotatesAdmissionAtFixedBoundariesWithDrainMargin) {
	const int64_t now = 1000000000LL;
	const auto deadline = now + 30000000000LL;
	std::vector<std::string> order{"late", "healthy", "critical"};
	auto assigned = [&](int host, int seconds) {
		causality::v1::PlanAssignment plan;
		plan.set_issued_ns(now);
		plan.set_expires_ns(deadline);
		plan.mutable_plan()->set_host(order.at(host));
		return PlanQuota::schedule(plan, order, 3, now + seconds * 1000000000LL);
	};
	EXPECT_TRUE(assigned(0, 0));
	EXPECT_FALSE(assigned(0, 8));
	EXPECT_FALSE(assigned(2, 0));
	EXPECT_TRUE(assigned(1, 10));
	EXPECT_FALSE(assigned(1, 20));
	EXPECT_TRUE(assigned(2, 20));
	EXPECT_FALSE(assigned(2, 30));
}
}  // namespace
}  // namespace etrace::collector
