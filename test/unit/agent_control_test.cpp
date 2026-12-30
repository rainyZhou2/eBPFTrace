#include <gtest/gtest.h>
#include <httplib.h>

#include <atomic>
#include <filesystem>
#include <future>
#include <mutex>
#include <nlohmann/json.hpp>
#include <sstream>
#include <thread>

#include "agent/control_server.h"
#include "testutil.h"

namespace etrace {
namespace {

class FakeDynamicSession final : public agent::DynamicSession {
public:
	explicit FakeDynamicSession(agent::FactOptions opts, std::atomic<int>& stops, uint64_t backlog = 4096)
	    : opts_(std::move(opts)), stops_(stops), backlog_(backlog) {}

	uint64_t backlog_bytes() const override { return backlog_; }
	bool healthy() const override { return !unhealthy_; }
	std::atomic_bool unhealthy_{false};
	void stop() noexcept override {
		if (!stopped_.exchange(true)) {
			stops_.fetch_add(1);
		}
	}

	agent::FactOptions opts_;

private:
	std::atomic<int>& stops_;
	uint64_t backlog_;
	std::atomic<bool> stopped_{false};
};

TEST(AgentControl, EnforcesAuthAndManagesDynamicJobSessions) {
	testing::TempDir tmp;
	const std::string sock_dir = tmp / "jobs";
	std::filesystem::create_directories(sock_dir);

	agent::ControlConfig cfg;
	cfg.http.listen = "127.0.0.1:0";
	cfg.http.tls.allow_insecure = true;
	cfg.tokens = {"operator-secret"};
	cfg.max_sessions = 2;
	cfg.batch.max_events = 128;
	cfg.session_budget.events_per_second = 10000;
	cfg.allowed_probes = {"sched_detail", "cgroup_quota", "nvidia_driver", "gpu_uvm"};
	cfg.socket_dir = sock_dir;
	cfg.validate();

	std::atomic<int> stops{0};
	std::ostringstream audit;
	FakeDynamicSession* active = nullptr;
	std::atomic<uint64_t> base_spool{1024};
	std::mutex opts_mutex;
	agent::FactOptions last_opts;
	agent::ControlServer ctrl(
	        cfg, "gpu-node-1", tmp.path(), [&] { return base_spool.load(); },
	        [&](const agent::FactOptions& fo) -> std::unique_ptr<agent::DynamicSession> {
		        std::lock_guard lock(opts_mutex);
		        last_opts = fo;
		        auto session = std::make_unique<FakeDynamicSession>(fo, stops, 2048);
		        active = session.get();
		        return session;
	        },
	        log::make(audit, log::Format::json, log::Level::info), {}, 80 << 10);

	httplib::Server srv;
	ctrl.routes(srv);
	int port = srv.bind_to_any_port("127.0.0.1");
	std::thread t([&] { srv.listen_after_bind(); });
	struct Guard {
		httplib::Server& s;
		std::thread& t;
		~Guard() {
			s.stop();
			if (t.joinable())
				t.join();
		}
	} guard{srv, t};
	srv.wait_until_ready();

	httplib::Client cli("http://127.0.0.1:" + std::to_string(port));
	// A subsecond connect budget keeps this numeric loopback request off glibc's async resolver under TSan.
	cli.set_connection_timeout(900ms);
	const httplib::Headers auth{{"Authorization", "Bearer operator-secret"}};

	// 1. Unauthenticated access must fail with 401.
	auto unauth = cli.Get("/api/v1/control/status");
	ASSERT_TRUE(unauth);
	EXPECT_EQ(unauth->status, 401);

	// 2. Bind job session via PUT /api/v1/control/sessions/pytorch-job-1.
	nlohmann::json body = {
	        {"target_pid", 4242},
	        {"cluster_tier", "medium"},
	        {"linux_events", true},
	        {"adaptive", true},
	        {"auto_followups", true},
	        {"allowed_probes", {"sched_detail", "cgroup_quota", "nvidia_driver", "gpu_uvm"}},
	        {"sdk_socket", sock_dir + "/pytorch-job-1/events.sock"},
	        {"trigger_step_ns", 200'000'000ULL},
	        {"trigger_ttft_ns", 100'000'000ULL},
	};
	auto put1 = cli.Put("/api/v1/control/sessions/pytorch-job-1", auth, body.dump(), "application/json");
	ASSERT_TRUE(put1);
	ASSERT_EQ(put1->status, 200) << put1->body;
	auto duplicate =
	        cli.Put("/api/v1/control/sessions/pytorch-job-1", auth,
	                R"({"target_pid":42,"target_pid":42,"allowed_probes":["sched_detail"]})", "application/json");
	ASSERT_TRUE(duplicate);
	EXPECT_EQ(duplicate->status, 400);
	{
		std::lock_guard lock(opts_mutex);
		EXPECT_EQ(last_opts.job_id, "pytorch-job-1");
		EXPECT_EQ(last_opts.batch.max_events, 128u);
		EXPECT_EQ(last_opts.target_pid, 4242u);
		EXPECT_EQ(last_opts.slo.step_ns, 200'000'000ULL);
		EXPECT_EQ(last_opts.kill_file, ctrl.kill_file_path());
		ASSERT_NE(active, nullptr);
		active->unhealthy_ = true;
		EXPECT_EQ(cli.Get("/api/v1/control/status", auth)->status, 503);
		active->unhealthy_ = false;
	}
	ASSERT_EQ(cli.Put("/api/v1/control/sessions/pytorch-job-1", auth, body.dump(), "application/json")->status,
	          200);
	EXPECT_EQ(stops.load(), 0);
	auto invalid = body;
	invalid["allowed_probes"] = {"rdma_verbs"};
	EXPECT_EQ(cli.Put("/api/v1/control/sessions/pytorch-job-1", auth, invalid.dump(), "application/json")->status,
	          400);
	invalid = body;
	invalid["target_pid"] = 4294967297ULL;
	EXPECT_EQ(cli.Put("/api/v1/control/sessions/pytorch-job-1", auth, invalid.dump(), "application/json")->status,
	          400);
	auto excessive = body;
	excessive["cluster_tier"] = "small";
	excessive["events_per_second"] = 10001;
	const auto denied =
	        cli.Put("/api/v1/control/sessions/pytorch-job-1", auth, excessive.dump(), "application/json");
	ASSERT_TRUE(denied);
	EXPECT_EQ(denied->status, 429);
	EXPECT_EQ(nlohmann::json::parse(denied->body)["resource"], "events_per_second");
	EXPECT_EQ(stops.load(), 0);
	auto oversized = body;
	oversized["trigger_p99_ns"] = 10'000'000;
	const auto rejected =
	        cli.Put("/api/v1/control/sessions/pytorch-job-1", auth, oversized.dump(), "application/json");
	ASSERT_TRUE(rejected);
	EXPECT_EQ(rejected->status, 400);
	EXPECT_EQ(stops.load(), 0);
	EXPECT_EQ(ctrl.active_session_count(), 1u);
	auto stale = auth;
	stale.emplace("If-Match", "stale");
	EXPECT_EQ(cli.Delete("/api/v1/control/sessions/pytorch-job-1", stale)->status, 412);
	EXPECT_EQ(stops.load(), 0);

	// 3. Status reflects active session and aggregated spool bytes (1024 + 2048 = 3072).
	auto st = cli.Get("/api/v1/control/status", auth);
	ASSERT_TRUE(st);
	ASSERT_EQ(st->status, 200);
	auto st_json = nlohmann::json::parse(st->body);
	EXPECT_EQ(st_json["node"], "gpu-node-1");
	EXPECT_EQ(st_json["budget_rejections"], 1u);
	EXPECT_EQ(st_json["committed_events_per_second"], 5000u);
	EXPECT_EQ(st_json["spool_bytes"], 3072u);
	ASSERT_EQ(st_json["active_sessions"].size(), 1u);
	EXPECT_EQ(st_json["active_sessions"][0]["job_id"], "pytorch-job-1");

	// 4. Reject path traversal in sdk_socket!
	auto bad_sock = body;
	bad_sock["sdk_socket"] = sock_dir + "/../../etc/passwd";
	auto res_bad = cli.Put("/api/v1/control/sessions/bad-job", auth, bad_sock.dump(), "application/json");
	ASSERT_TRUE(res_bad);
	EXPECT_EQ(res_bad->status, 400);

	// 5. Enforce max_sessions = 2 capacity bound.
	auto body2 = body;
	body2["sdk_socket"] = sock_dir + "/pytorch-job-2/events.sock";
	ASSERT_EQ(cli.Put("/api/v1/control/sessions/pytorch-job-2", auth, body2.dump(), "application/json")->status,
	          200);
	auto body3 = body;
	body3["sdk_socket"] = sock_dir + "/pytorch-job-3/events.sock";
	EXPECT_EQ(cli.Put("/api/v1/control/sessions/pytorch-job-3", auth, body3.dump(), "application/json")->status,
	          429);

	// 6. Freeze CAI via POST /api/v1/control/cai -> creates kill_file sentinel on disk!
	auto freeze = cli.Post("/api/v1/control/cai", auth, R"({"adaptive_frozen":true})", "application/json");
	ASSERT_TRUE(freeze);
	ASSERT_EQ(freeze->status, 200);
	EXPECT_TRUE(ctrl.adaptive_frozen());
	EXPECT_TRUE(std::filesystem::exists(ctrl.kill_file_path()));

	auto unfreeze = cli.Post("/api/v1/control/cai", auth, R"({"adaptive_frozen":false})", "application/json");
	ASSERT_TRUE(unfreeze);
	ASSERT_EQ(unfreeze->status, 200);
	EXPECT_FALSE(ctrl.adaptive_frozen());
	EXPECT_FALSE(std::filesystem::exists(ctrl.kill_file_path()));
	auto malformed = cli.Post("/api/v1/control/cai", auth, R"({"adaptive_frozen":true,"adaptive_frozen":false})",
	                          "application/json");
	ASSERT_TRUE(malformed);
	EXPECT_EQ(malformed->status, 400);
	const auto protected_file = tmp / "unrelated";
	testing::write_file(protected_file, "intact");
	std::filesystem::create_symlink(protected_file, ctrl.kill_file_path());
	auto unsafe = cli.Post("/api/v1/control/cai", auth, R"({"adaptive_frozen":true})", "application/json");
	ASSERT_TRUE(unsafe);
	EXPECT_EQ(unsafe->status, 500);
	EXPECT_EQ(testing::read_file(protected_file), "intact");
	std::filesystem::remove(ctrl.kill_file_path());
	std::filesystem::create_hard_link(protected_file, ctrl.kill_file_path());
	auto linked = cli.Post("/api/v1/control/cai", auth, R"({"adaptive_frozen":true})", "application/json");
	ASSERT_TRUE(linked);
	EXPECT_EQ(linked->status, 500);
	EXPECT_EQ(testing::read_file(protected_file), "intact");
	std::filesystem::remove(ctrl.kill_file_path());

	// 7. Unbind session on Job completion -> stops session cleanly.
	auto del1 = cli.Delete("/api/v1/control/sessions/pytorch-job-1", auth);
	ASSERT_TRUE(del1);
	EXPECT_EQ(del1->status, 200);
	EXPECT_EQ(stops.load(), 1);
	EXPECT_EQ(ctrl.active_session_count(), 1u);

	ctrl.close();
	EXPECT_EQ(stops.load(), 2);
	auto closed = cli.Post("/api/v1/control/cai", auth, R"({"adaptive_frozen":true})", "application/json");
	ASSERT_TRUE(closed);
	EXPECT_EQ(closed->status, 503);
	EXPECT_FALSE(std::filesystem::exists(ctrl.kill_file_path()));
	EXPECT_NE(audit.str().find("cai_freeze"), std::string::npos);
	EXPECT_NE(audit.str().find("session_bind"), std::string::npos);
	EXPECT_NE(audit.str().find("session_unbind"), std::string::npos);
	for (const auto* value : {"operator-secret", "pytorch-job-1", "gpu-node-1"})
		EXPECT_EQ(audit.str().find(value), std::string::npos);
}

TEST(AgentControl, ConcurrentReservationAndShutdownFenceLateStartup) {
	testing::TempDir tmp;
	const auto path = tmp / "control.sock";
	agent::ControlConfig cfg;
	cfg.http.listen = "127.0.0.1:0";
	cfg.http.tls.allow_insecure = true;
	cfg.tokens = {"operator-secret"};
	cfg.allowed_probes = {"sched_detail"};
	cfg.session_budget.events_per_second = 2500;
	cfg.default_cluster_tier = "large";
	cfg.validate();
	std::atomic<int> stops{0};
	std::promise<void> entered, release;
	auto gate = release.get_future().share();
	agent::ControlServer ctrl(
	        cfg, "node", tmp.path(), [] { return 0; },
	        [&](const agent::FactOptions& fo) -> std::unique_ptr<agent::DynamicSession> {
		        entered.set_value();
		        if (gate.wait_for(std::chrono::seconds(5)) != std::future_status::ready)
			        return {};
		        return std::make_unique<FakeDynamicSession>(fo, stops);
	        },
	        log::Logger::discard());
	httplib::Server server;
	server.set_address_family(AF_UNIX);
	ctrl.routes(server);
	ASSERT_TRUE(server.bind_to_port(path, 80));
	std::jthread serving([&] { server.listen_after_bind(); });
	server.wait_until_ready();
	auto bind = [&](std::string id) {
		httplib::Client client(path, 80);
		client.set_address_family(AF_UNIX);
		client.set_read_timeout(8, 0);
		auto res = client.Put("/api/v1/control/sessions/" + id, {{"Authorization", "Bearer operator-secret"}},
		                      R"({"target_pid":42,"allowed_probes":["sched_detail"]})", "application/json");
		return res ? res->status : -1;
	};
	auto initial = std::async(std::launch::async, bind, "work");
	const auto status = entered.get_future().wait_for(std::chrono::seconds(3));
	EXPECT_EQ(status, std::future_status::ready);
	if (status == std::future_status::ready) {
		EXPECT_EQ(bind("work"), 409);
		EXPECT_EQ(bind("second"), 429);
	}
	ctrl.close();
	release.set_value();
	EXPECT_EQ(initial.get(), 503);
	server.stop();
	serving.join();
	EXPECT_EQ(stops.load(), 1);
	EXPECT_EQ(ctrl.active_session_count(), 0u);
}

TEST(AgentControl, ReservesResourcesConservativelyAcrossTierChanges) {
	const auto cfg = config::parse<agent::ControlConfig>(
	        "session_budget: {rss_bytes: 536870912, map_bytes: 134217728, cpu_millis: 100, "
	        "export_bytes_per_second: 2097152, bpf_cpu_millis: 30}");
	agent::DynamicSessionSpec spec{
	        .job_id = "job", .cluster_tier = "large", .target_pid = 42, .allowed_probes = {"sched_detail"}};
	auto used = agent::policy::reservation(spec.to_fact_options("/tmp/freeze"));
	used += used;
	EXPECT_TRUE(used.exceeds(cfg.session_budget).empty());
	used += agent::policy::reservation(spec.to_fact_options("/tmp/freeze"));
	EXPECT_EQ(used.exceeds(cfg.session_budget), "export_bytes_per_second");
	auto custom = agent::policy::reservation(agent::FactOptions{});
	custom += used;
	EXPECT_EQ(custom.export_bytes_per_second, UINT64_MAX);
	EXPECT_FALSE(custom.exceeds(cfg.session_budget).empty());
}

TEST(AgentControl, DynamicBudgetCannotExceedTier) {
	agent::DynamicSessionSpec spec{.job_id = "job",
	                               .cluster_tier = "large",
	                               .target_pid = 42,
	                               .allowed_probes = {"sched_detail"},
	                               .events_per_second = 90000};
	EXPECT_EQ(spec.to_fact_options("/tmp/freeze").events_per_second, 2500u);
	spec.events_per_second = 500;
	EXPECT_EQ(spec.to_fact_options("/tmp/freeze").events_per_second, 500u);
}

TEST(AgentControl, ConfigFailsClosedWithoutAuth) {
	agent::ControlConfig cfg;
	cfg.http.listen = ":9435";
	cfg.http.tls.allow_insecure = true;
	EXPECT_THROW(cfg.validate(), Error) << "enabled control plane without tokens or mTLS must fail closed";
}

}  // namespace
}  // namespace etrace
