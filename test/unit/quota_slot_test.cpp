#include "collector/causality/quota_slot.h"
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include "platform/error.h"

namespace etrace::collector {
namespace {
using Json = nlohmann::json;
struct Ledger final : causality::LeaseHttpClient {
	Json lease = {{"metadata",
	               {{"resourceVersion", "1"},
	                {"uid", "test"},
	                {"annotations", {{"etrace.io/plan-budget", "preserved"}}}}}};
	bool conflict = false;
	int version = 1;
	causality::HttpResponse get(const std::string&) override { return {200, lease.dump()}; }
	causality::HttpResponse put(const std::string&, const std::string& body) override {
		auto update = Json::parse(body);
		if (conflict || update["metadata"]["resourceVersion"] != lease["metadata"]["resourceVersion"])
			return {409, {}};
		lease = update;
		lease["metadata"]["resourceVersion"] = std::to_string(++version);
		return {200, lease.dump()};
	}
	causality::HttpResponse post(const std::string&, const std::string&) override {
		ADD_FAILURE();
		return {};
	}
};

TEST(QuotaSlot, SplitsLimitsWithoutRoundingUp) {
	const auto part = local_quota({2000001, 16777216, 6001, 8192}, 2);
	EXPECT_EQ(part.bytes_per_second, 1000000u);
	EXPECT_EQ(part.events_per_second, 3000u);
	EXPECT_THROW(local_quota({1, 8388608, 0, 0}, 2), Error);
	EXPECT_THROW(local_quota({0, 0, 9999, 2048}, 32), Error);
}
TEST(QuotaSlot, BoundsReplicasAndReclaimsOnlyAnUnchangedGrant) {
	Ledger db;
	QuotaSlot a(db, "ns", "tenant", 2, "scope"), b(db, "ns", "tenant", 2, "scope"),
	        c(db, "ns", "tenant", 2, "scope");
	const auto start = std::chrono::steady_clock::now();
	EXPECT_FALSE(a.valid(start));
	ASSERT_TRUE(a.refresh(start));
	ASSERT_TRUE(b.refresh(start));
	EXPECT_FALSE(c.refresh(start));
	EXPECT_TRUE(a.valid(start + 19s));
	EXPECT_FALSE(a.valid(start + 20s));
	EXPECT_TRUE(b.refresh(start + 18s));
	EXPECT_FALSE(c.refresh(start + 19s));
	EXPECT_TRUE(c.refresh(start + 22s));
	EXPECT_FALSE(a.refresh(start + 22s));
	EXPECT_FALSE(a.valid(start + 22s));
	EXPECT_EQ(db.lease["metadata"]["annotations"]["etrace.io/plan-budget"], "preserved");
}
TEST(QuotaSlot, NoLocalGrantOnConflictOrPolicyDrift) {
	Ledger db;
	QuotaSlot a(db, "ns", "tenant", 2, "scope"), b(db, "ns", "tenant", 2, "new");
	auto start = std::chrono::steady_clock::now();
	db.conflict = true;
	EXPECT_FALSE(a.refresh(start));
	EXPECT_FALSE(a.valid(start));
	db.conflict = false;
	EXPECT_TRUE(a.refresh(start));
	EXPECT_FALSE(b.refresh(start));
	EXPECT_FALSE(b.valid(start));
	db.lease["metadata"]["deletionTimestamp"] = "deleting";
	EXPECT_FALSE(a.refresh(start + 1s));
	EXPECT_FALSE(a.valid(start + 21s));
}
}  // namespace
}  // namespace etrace::collector
