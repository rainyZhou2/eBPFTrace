#include <gtest/gtest.h>

#include <cstdlib>

#include "app/query.h"

#include "causality/engine.h"
#include "storage/clickhouse/clickhouse.h"

namespace etrace {
namespace {

TEST(QueryConfig, EnablesCausalityOnlyWithScopedTLS) {
	auto settings = R"(
http:
  tls: {enabled: true, cert_file: server.pem, key_file: server.key}
auth:
  tokens: [tenant-token]
causality_tenant: tenant
storage:
  driver: clickhouse
  options: {addrs: ["localhost:9000"], causality_enabled: true}
)";
	EXPECT_EQ(config::parse<app::query::Config>(settings).causality_tenant, "tenant");
	EXPECT_THROW(config::parse<app::query::Config>(R"(
auth: {allow_unauthenticated: true}
causality_tenant: tenant
storage:
  driver: clickhouse
  options: {addrs: ["localhost:9000"], causality_enabled: true}
)"),
	             Error);
}

TEST(ClickHouse, CausalityRetriesLateRevisionAndTenantIsolation) {
	namespace v1 = causality::v1;
	const auto* address = std::getenv("ETRACE_CLICKHOUSE_ADDR");
	if (!address) {
		GTEST_SKIP() << "ETRACE_CLICKHOUSE_ADDR not set";
	}
	storage::clickhouse::Options options;
	options.addrs = {address};
	if (const auto* user = std::getenv("ETRACE_CLICKHOUSE_USER")) {
		options.username = user;
	}
	if (const auto* password = std::getenv("ETRACE_CLICKHOUSE_PASSWORD")) {
		options.password = password;
	}
	const auto current = unix_nano(now());
	options.database = "etrace_causality_test_" + std::to_string(current);
	options.causality_enabled = true;
	options.max_open_conns = 1;
	storage::clickhouse::Store store(options);
	struct Database {
		storage::clickhouse::Store& store;
		const std::string& name;
		~Database() {
			try {
				store.execute("DROP DATABASE IF EXISTS " + storage::clickhouse::quote_ident(name));
			} catch (const std::exception&) {
			}
		}
	} database{store, options.database};

	v1::FactBatch batch;
	batch.set_batch_id("batch");
	auto* fact = batch.add_events();
	fact->mutable_id()->set_source_instance("source");
	fact->mutable_id()->set_sequence(1);
	fact->set_schema_version(1);
	fact->set_host_id("node");
	fact->set_job_id("job");
	fact->set_provider("test");
	fact->mutable_stamp()->set_domain("monotonic");
	fact->mutable_stamp()->set_calibration_epoch(1);
	fact->mutable_stamp()->set_normalized_ns(current - 100);
	fact->mutable_stamp()->set_uncertainty_ns(0);
	fact->mutable_execution()->set_kind(v1::CPU_EXECUTION);
	fact->mutable_execution()->set_predecessors_complete(true);
	*fact->mutable_execution()->mutable_end() = fact->stamp();
	fact->mutable_execution()->mutable_end()->set_raw_ns(25);
	fact->mutable_execution()->mutable_end()->set_normalized_ns(current - 75);

	v1::DiagnosisRequest request;
	request.set_job_id("job");
	request.set_begin_ns(current - 1000);
	request.set_end_ns(current);
	*request.mutable_target() = fact->id();
	store.submit("tenant", "req", request);
	store.submit("tenant", "req", request);
	auto conflicting = request;
	conflicting.set_begin_ns(current - 1001);
	EXPECT_THROW(store.submit("tenant", "req", conflicting), causality::RequestConflict);
	EXPECT_FALSE(store.diagnosis("other", "req", {}).has_value());
	auto jobs = store.pending("tenant", 8);
	ASSERT_EQ(jobs.size(), 1u);
	EXPECT_EQ(jobs[0].revision, 1u);
	auto missing = causality::solve(store.load("tenant", jobs[0], 10, 65536));
	EXPECT_EQ(missing.status(), "PARTIAL");
	store.publish("tenant", jobs[0], missing, "missing");
	store.write_facts("tenant", batch);
	store.write_facts("tenant", batch);
	store.write_facts("other", batch);
	jobs = store.pending("tenant", 8);
	ASSERT_EQ(jobs.size(), 1u);
	EXPECT_EQ(jobs[0].revision, 2u);
	auto scoped = store.load("tenant", jobs[0], 10, 65536);
	ASSERT_EQ(scoped.events_size(), 1);
	EXPECT_FALSE(store.load("tenant", jobs[0], 10, 65536).truncated());
	auto solved = causality::solve(scoped);
	EXPECT_EQ(solved.status(), "COMPLETE");
	EXPECT_EQ(solved.critical_path().duration().upper_ns(), 25u);
	auto* plan = solved.mutable_suggested_probe_plan();
	plan->set_host("node");
	plan->set_provider("etrace-linux");
	plan->set_ttl_seconds(30);
	plan->add_sources("futex_sync");
	store.publish("tenant", jobs[0], solved, "loaded");
	v1::PlanRequest poll;
	poll.set_host_id("node");
	poll.set_job_id("job");
	EXPECT_EQ(store.probe_plan("tenant", poll).diagnosis_id(), "req");
	poll.set_feedback_profile(std::string(64, 'a'));
	auto untrained = store.probe_plan("tenant", poll);
	EXPECT_EQ(untrained.feedback_profile(), poll.feedback_profile());
	EXPECT_TRUE(untrained.feedback().empty());
	poll.clear_feedback_profile();
	EXPECT_FALSE(store.probe_plan("other", poll).has_plan());
	poll.set_host_id("other");
	EXPECT_FALSE(store.probe_plan("tenant", poll).has_plan());
	poll.set_host_id("node");
	auto stale = solved;
	stale.set_status("FAILED");
	EXPECT_THROW(store.publish("tenant", jobs[0], stale, "bad"), causality::RequestConflict);
	const auto first_revision = store.diagnosis("tenant", "req", 1);
	ASSERT_TRUE(first_revision);
	EXPECT_EQ(first_revision->status(), "PARTIAL");
	const auto latest = store.diagnosis("tenant", "req", {});
	ASSERT_TRUE(latest);
	EXPECT_EQ(latest->graph_revision(), 2u);
	EXPECT_TRUE(store.pending("tenant", 8).empty());
	EXPECT_TRUE(store.cancel("tenant", "req"));
	const auto cancelled = store.diagnosis("tenant", "req", {});
	ASSERT_TRUE(cancelled);
	EXPECT_EQ(cancelled->status(), "CANCELLED");
	EXPECT_FALSE(store.probe_plan("tenant", poll).has_plan());
	const auto audited = store.diagnosis("tenant", "req", 1);
	ASSERT_TRUE(audited);
	EXPECT_EQ(audited->SerializeAsString(), first_revision->SerializeAsString());
	EXPECT_FALSE(store.cancel("other", "req"));
}

}  // namespace
}  // namespace etrace
