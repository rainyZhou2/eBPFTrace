#include "collector/causality/plan_quota.h"
#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>
#include <mutex>
#include <nlohmann/json.hpp>
#include <set>
#include <thread>
#include "analysis/probe_plan.h"
#include "app/collector.h"
#include "collector/grpc.h"
#include "coordinator/grant_store.h"
#include "graph_worker/k8s_lease.h"
#include "platform/digest.h"
#include "platform/grpc.h"
#include "storage/causality.h"
#include "testutil.h"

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

TEST(PlanQuota, RevisionOneParentsRotateBeforeTruncatingLargeInventories) {
	std::vector<causality::v1::ProbePlan> plans(180);
	std::vector<causality::v1::ProbePlan*> order;
	for (unsigned i = 0; i < plans.size(); ++i) {
		plans[i].set_host("host-" + std::to_string(i));
		plans[i].set_host_role(i < 120 ? "late_member" : i == 120 ? "healthy_control" : "candidate");
		order.push_back(&plans[i]);
	}
	std::set<std::string> seen;
	for (unsigned i = 0; i < 80; ++i) {
		auto selected = order;
		const auto seed = sha256_hex(std::to_string(i));
		causality::prioritize_probe_hosts(selected, seed, 1);
		auto replay = order;
		causality::prioritize_probe_hosts(replay, seed, 1);
		ASSERT_EQ(selected, replay);
		EXPECT_EQ(selected[0]->host_role(), "late_member");
		EXPECT_EQ(selected[1]->host_role(), "healthy_control");
		for (size_t n = 0; n < 64; ++n)
			seen.insert(selected[n]->host());
	}
	EXPECT_EQ(seen.size(), plans.size());
}

TEST(PlanQuota, LargeJobReservesRoomForPeersAfterPrioritySorting) {
	std::vector<std::string> eligible;
	for (size_t i = 0; i < 64; ++i)
		eligible.push_back("node-" + std::to_string(i));
	const auto issued = unix_nano(etrace::now());
	std::set<std::string> selected;
	for (size_t i = 0; i < 60; ++i) {
		PlanQuota cold(4);
		const auto parent = sha256_hex("job-parent-" + std::to_string(i));
		for (const auto& host : eligible) {
			causality::v1::PlanAssignment assignment;
			assignment.set_diagnosis_id(parent);
			assignment.set_issued_ns(issued);
			assignment.set_revision(1);
			assignment.set_expires_ns(issued + 8000000000LL);
			assignment.mutable_plan()->set_host(host);
			int64_t started = 0;
			if (cold.reserve_plan("tenant", "job", parent + host, assignment, eligible, 1200, issued,
			                      started))
				selected.insert(host);
		}
	}
	EXPECT_GT(selected.size(), 20u);
	EXPECT_TRUE(selected.contains(eligible.front()));
}

TEST(PlanQuota, MoreThanOnePageRotatesAfterSuccessfulGrants) {
	PlanQuota quota(4);
	std::vector<std::string> hosts;
	for (unsigned i = 0; i < 137; ++i)
		hosts.push_back("worker-" + std::to_string(i));
	std::set<std::string> served;
	for (unsigned round = 0; round < 35; ++round) {
		const int64_t issued = 1'000'000'000LL + round * 12'000'000'000LL;
		for (const auto& host : hosts) {
			causality::v1::PlanAssignment assignment;
			assignment.set_diagnosis_id(sha256_hex("repeat"));
			assignment.set_issued_ns(issued);
			assignment.set_expires_ns(issued + 8'000'000'000LL);
			assignment.set_revision(1);
			assignment.mutable_plan()->set_host(host);
			int64_t started = 0;
			if (quota.reserve_plan("tenant", "job", host + std::to_string(round), assignment, hosts,
			                       hosts.size(), issued, started))
				served.insert(host);
		}
	}
	EXPECT_EQ(served.size(), hosts.size());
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

TEST(PlanQuota, HierarchicalStormGateEnforcesRackCapsAndRollsBackOnDownstreamLeaseConflict) {
	Ledger ledger;
	causality::HierarchicalLimits limits;
	limits.cluster = 3;
	limits.rack = 2;
	limits.tenant_in_cluster = 4;
	limits.host = 1;
	coordinator::FencedGrantStore store("epoch-1", limits, 20'000'000'000LL, 1'000'000'000LL);

	PlanQuota quota(4, &ledger, "ns");
	quota.attach_storm_grants(&store, "cluster-a", [](std::string_view host) {
		return host.starts_with("r0-") ? std::string("rack-0") : std::string("rack-1");
	});

	const int64_t now = 1'000'000'000LL;
	const int64_t until = now + 10'000'000'000LL;
	EXPECT_GT(quota.reserve("tenant", "job-1", "r0-h1", "p1", 10, now, until), 0u);
	EXPECT_GT(quota.reserve("tenant", "job-2", "r0-h2", "p2", 10, now, until), 0u);
	EXPECT_EQ(quota.reserve("tenant", "job-3", "r0-h3", "p3", 10, now, until), 0u);

	ledger.conflict = true;
	EXPECT_EQ(quota.reserve("tenant", "job-3", "r1-h1", "p4", 10, now, until), 0u);
	ledger.conflict = false;
	EXPECT_GT(quota.reserve("tenant", "job-4", "r1-h2", "p5", 10, now, until), 0u);
}

TEST(PlanQuota, HierarchicalStormGateFencesReallocationUntilWithdrawalConfirmed) {
	causality::HierarchicalLimits limits;
	limits.cluster = 4;
	limits.rack = 2;
	limits.tenant_in_cluster = 4;
	limits.host = 1;
	coordinator::FencedGrantStore store("epoch-1", limits, 20'000'000'000LL, 2'000'000'000LL);

	PlanQuota quota(4);
	quota.attach_storm_grants(&store, "cluster-a", [](std::string_view) { return std::string("rack-0"); });

	const int64_t now = 1'000'000'000LL;
	const int64_t until = now + 10'000'000'000LL;
	const auto f1 = quota.reserve("tenant", "job-1", "h1", "plan-1", 20, now, until);
	const auto f2 = quota.reserve("tenant", "job-2", "h2", "plan-2", 20, now, until);
	ASSERT_GT(f1, 0u);
	ASSERT_GT(f2, 0u);

	const auto ref1 = causality::fenced_plan_id(sha256_hex("plan-1"), f1 * 2);
	ASSERT_GT(quota.revoke("tenant", "job-1", "h1", ref1, now + 1), 0u);
	EXPECT_EQ(quota.reserve("tenant", "job-3", "h3", "plan-3", 20, now + 2, until), 0u);

	EXPECT_TRUE(quota.confirm_withdrawn("tenant", "job-1", "h1", now + 3));
	EXPECT_GT(quota.reserve("tenant", "job-3", "h3", "plan-3", 20, now + 4, until), 0u);
}

TEST(PlanQuota, ConcurrentHierarchicalStormReservationsAndWithdrawalsAreRaceFree) {
	causality::HierarchicalLimits limits{};
	limits.global = 80;
	limits.cluster = 4;
	limits.rack = 2;
	limits.tenant_in_cluster = 4;
	limits.host = 1;
	coordinator::FencedGrantStore store("epoch-concurrent", limits, 20'000'000'000LL, 1'000'000'000LL);

	PlanQuota quota(8);
	quota.attach_storm_grants(&store, "cluster-a", [](std::string_view host) {
		return host.ends_with("0") || host.ends_with("2") ? std::string("rack-even") : std::string("rack-odd");
	});

	std::atomic<uint32_t> granted{0};
	std::vector<std::jthread> workers;
	for (int t = 0; t < 8; ++t) {
		workers.emplace_back([&, t] {
			const std::string host = "h" + std::to_string(t % 4);
			const std::string job = "job-" + std::to_string(t % 4);
			for (int round = 0; round < 20; ++round) {
				const int64_t ts = 10'000'000'000LL + round * 1'000'000LL + t * 1000LL;
				const std::string plan = "plan-" + std::to_string(t) + "-" + std::to_string(round);
				const auto fence =
				        quota.reserve("tenant", job, host, plan, 10, ts, ts + 5'000'000'000LL);
				if (fence > 0) {
					++granted;
					const auto ref = causality::fenced_plan_id(sha256_hex(plan), fence * 2);
					(void)quota.revoke("tenant", job, host, ref, ts + 100);
					(void)quota.confirm_withdrawn("tenant", job, host, ts + 200);
				}
			}
		});
	}
	workers.clear();
	EXPECT_GT(granted.load(), 0u);
}

class FakeIngester final : public Ingester {
public:
	bool ingest(const model::Batch&) override { return false; }
};

class PlanRepo final : public causality::Repository {
public:
	std::mutex mu;
	std::map<std::string, std::vector<causality::Artifact>> stored;
	std::map<std::string, std::string> diag_jobs;

	causality::v1::PlanAssignment probe_plan(std::string_view, const causality::v1::PlanRequest& req) override {
		std::lock_guard lock(mu);
		causality::v1::PlanAssignment out;
		const auto ts = unix_nano(etrace::now());
		const auto did = sha256_hex("diag-" + req.job_id());
		diag_jobs[did] = req.job_id();
		out.set_diagnosis_id(did);
		out.set_revision(1);
		out.set_issued_ns(ts);
		out.set_expires_ns(ts + 10'000'000'000LL);
		auto* p = out.mutable_plan();
		p->set_host(req.host_id());
		p->set_provider("etrace-linux");
		p->add_sources("futex_sync");
		p->add_covered_gaps("missing_mutex_release");
		p->set_ttl_seconds(10);
		return out;
	}

	std::optional<causality::v1::Diagnosis> diagnosis(std::string_view, std::string_view id,
	                                                  std::optional<uint64_t>) override {
		std::lock_guard lock(mu);
		causality::v1::Diagnosis d;
		const auto it = diag_jobs.find(std::string(id));
		d.set_job_id(it != diag_jobs.end() ? it->second : "job-1");
		d.set_graph_revision(1);
		d.set_status("PARTIAL");
		return d;
	}

	void save_artifact(std::string_view, std::string_view id, uint64_t, int64_t, causality::ArtifactKind,
	                   const causality::Artifact& item) override {
		std::lock_guard lock(mu);
		stored[std::string(id)].push_back(item);
	}

	std::vector<causality::Artifact> artifacts(std::string_view, std::string_view id, uint64_t, int64_t fence,
	                                           causality::ArtifactKind, size_t) override {
		std::lock_guard lock(mu);
		const auto it = stored.find(std::string(id));
		if (it == stored.end())
			return {};
		if (fence == 0)
			return it->second;
		std::vector<causality::Artifact> matching;
		for (const auto& a : it->second) {
			causality::v1::PlanAssignment grant;
			if (grant.ParseFromString(a.data) && static_cast<int64_t>(grant.fence()) == fence) {
				matching.push_back(a);
			}
		}
		return matching;
	}

	void write_facts(std::string_view, const causality::v1::FactBatch&) override {}
	std::vector<causality::Job> pending(std::string_view, size_t) override { return {}; }
	causality::v1::WindowInput load(std::string_view, const causality::Job&, size_t, size_t) override { return {}; }
	void publish(std::string_view, const causality::Job&, const causality::v1::Diagnosis&,
	             std::string_view) override {}
	void fail_job(std::string_view, const causality::Job&, std::string_view, int64_t) override {}
	bool cancelled(std::string_view, std::string_view) override { return false; }
	bool cancel(std::string_view, std::string_view) override { return false; }
	std::vector<causality::Followup> followups(std::string_view, std::string_view, std::string_view) override {
		return {};
	}
	void submit(std::string_view, std::string_view, const causality::v1::DiagnosisRequest&) override {}
	std::vector<causality::v1::Event> capabilities(std::string_view, std::string_view, std::string_view) override {
		return {};
	}
	int64_t snapshot_expiration(int64_t cutoff) const override { return cutoff + 3600'000'000'000LL; }
};

TEST(CollectorStormConfig, DecodesValidatesAndEnforcesRackCapAndWithdrawalThroughGrpcHandler) {
	const auto cfg = config::parse<app::collector::Config>(R"(
storage:
  driver: clickhouse
  options:
    addrs: ["127.0.0.1:9000"]
    causality_enabled: true
grpc:
  listen: "127.0.0.1:4317"
  tls:
    enabled: true
    cert_file: "/tmp/s.pem"
    key_file: "/tmp/s.key"
tokens: ["tok-h1", "tok-h2", "tok-h3"]
causality_tenant: "tenant-prod"
fact_policy:
  plan_host_limit: 4
  evidence_grants:
    - {token: "tok-h1", job: "job-1", host: "h1", provider: "etrace-linux"}
    - {token: "tok-h2", job: "job-2", host: "h2", provider: "etrace-linux"}
    - {token: "tok-h3", job: "job-3", host: "h3", provider: "etrace-linux"}
  storm_grants:
    enabled: true
    allocation_epoch: "epoch-7"
    cluster_uid: "cluster-east"
    global_limit: 80
    cluster_limit: 2
    rack_limit: 1
    tenant_in_cluster_limit: 2
    host_limit: 1
    max_ttl: 20s
    clock_skew_guard: 1s
    host_racks:
      - {host: "h1", rack: "rack-a"}
      - {host: "h2", rack: "rack-a"}
)");
	cfg.validate();
	EXPECT_TRUE(cfg.fact_policy.storm_grants.enabled);
	EXPECT_EQ(cfg.fact_policy.storm_grants.cluster_uid, "cluster-east");
	EXPECT_EQ(cfg.fact_policy.storm_grants.rack_limit, 1U);

	auto invalid_cfg = cfg;
	invalid_cfg.fact_policy.storm_grants.rack_limit = 5;
	EXPECT_THROW(invalid_cfg.validate(), Error);

	FakeIngester ing;
	PlanRepo repo;
	GrpcHandler handler(ing, Auth(cfg.auth_config()), {}, log::Logger::discard(), &repo, cfg.causality_tenant,
	                    cfg.fact_policy);
	grpcx::ServerConfig sc;
	sc.listen = "127.0.0.1:0";
	sc.graceful_timeout = 1s;
	grpcx::Server server(sc, log::Logger::discard());
	server.register_service(&handler);
	std::jthread listening([&](std::stop_token stop) { server.run(stop); });
	ASSERT_TRUE(testing::wait_for([&] { return server.bound_port() != 0; }));

	auto channel = grpc::CreateChannel("127.0.0.1:" + std::to_string(server.bound_port()),
	                                   grpc::InsecureChannelCredentials());
	auto stub = etrace::v1::IngestService::NewStub(channel);

	auto poll_as = [&](const std::string& job, const std::string& host, const std::string& tok) {
		grpc::ClientContext ctx;
		ctx.AddMetadata("authorization", "Bearer " + tok);
		causality::v1::PlanRequest req;
		req.set_job_id(job);
		req.set_host_id(host);
		causality::v1::PlanAssignment resp;
		EXPECT_TRUE(stub->PollPlan(&ctx, req, &resp).ok());
		return resp;
	};

	const auto r1 = poll_as("job-1", "h1", "tok-h1");
	ASSERT_TRUE(r1.has_plan());
	EXPECT_GT(r1.fence(), 0U);

	const auto r2_blocked = poll_as("job-2", "h2", "tok-h2");
	EXPECT_FALSE(r2_blocked.has_plan());

	const auto r3_unknown_rack = poll_as("job-3", "h3", "tok-h3");
	ASSERT_TRUE(r3_unknown_rack.has_plan());

	auto withdraw_grant = [&](const causality::v1::PlanAssignment& g, const std::string& job,
	                          const std::string& host, const std::string& tok) {
		for (const char* st : {"ACCEPTED", "APPLIED", "EXPIRED"}) {
			grpc::ClientContext ctx;
			ctx.AddMetadata("authorization", "Bearer " + tok);
			causality::v1::PlanOutcome out;
			out.set_diagnosis_id(g.diagnosis_id());
			out.set_plan_id(g.plan_id());
			out.set_job_id(job);
			out.set_host(host);
			out.set_revision(g.revision());
			out.set_fence(g.fence());
			out.set_policy_epoch(g.policy_epoch());
			const auto ts = unix_nano(etrace::now());
			out.set_observed_ns(ts);
			if (std::string_view(st) != "ACCEPTED")
				out.set_started_ns(g.grant_start_ns());
			if (std::string_view(st) == "APPLIED")
				out.add_active_probes("futex_sync");
			if (std::string_view(st) == "EXPIRED")
				out.set_stopped_ns(ts);
			out.set_state(st);
			etrace::v1::PushResponse push_resp;
			ASSERT_TRUE(stub->ReportPlanOutcome(&ctx, out, &push_resp).ok());
		}
	};

	withdraw_grant(r1, "job-1", "h1", "tok-h1");
	withdraw_grant(r3_unknown_rack, "job-3", "h3", "tok-h3");

	const auto r2_unblocked = poll_as("job-2", "h2", "tok-h2");
	EXPECT_TRUE(r2_unblocked.has_plan());
}
}  // namespace
}  // namespace etrace::collector
