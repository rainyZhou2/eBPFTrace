#include <gtest/gtest.h>
#include <httplib.h>
#include <atomic>
#include <future>
#include <nlohmann/json.hpp>
#include <sstream>

#include "agent/control_server.h"
#include "agent/source/linux/source.h"
#include "agent/source/process_scope.h"
#include "testutil.h"

namespace etrace::agent {
namespace {
using Json = nlohmann::json;

ControlConfig binding_config() {
	ControlConfig cfg;
	cfg.http.listen = "127.0.0.1:0";
	cfg.http.tls.enabled = true;
	cfg.http.tls.require_client_cert = true;
	cfg.http.tls.cert_file = "cert";
	cfg.http.tls.key_file = "key";
	cfg.http.tls.ca_file = "ca";
	cfg.tokens = {"operator"};
	cfg.multi_bindings = true;
	cfg.require_pod_identity = true;
	cfg.allowed_probes = {"sched_detail"};
	cfg.tenant = "tenant";
	cfg.cluster_uid = "cluster";
	cfg.node_uid = "node-uid";
	cfg.session_budget.events_per_second = 10000;
	return cfg;
}

BindingIdentity identity(uint32_t pid) {
	return {"tenant",
	        "cluster",
	        "job",
	        "attempt",
	        "policy",
	        "node-uid",
	        pid < 104 ? "pod-a" : "pod-b",
	        "containerd://" + std::string(64, 'a'),
	        pid,
	        1000000,
	        4026531836};
}

Json command(uint32_t pid, uint64_t request, uint64_t generation = 1) {
	return {{"binding_id", identity(pid).digest()},
	        {"controller_uid", "policy"},
	        {"generation", generation},
	        {"request_id", std::to_string(request)}};
}

TEST(Bindings, ScopeAndLeaseFailClosed) {
	auto cfg = binding_config();
	EXPECT_NO_THROW(cfg.validate());
	cfg.require_pod_identity = false;
	EXPECT_THROW(cfg.validate(), Error);
	cfg = binding_config();
	cfg.http.tls.require_client_cert = false;
	EXPECT_THROW(cfg.validate(), Error);
	cfg = binding_config();
	cfg.tokens.clear();
	EXPECT_THROW(cfg.validate(), Error);
	cfg = binding_config();
	cfg.node_uid.clear();
	EXPECT_THROW(cfg.validate(), Error);
	EXPECT_EQ(identity(100).digest(), "d6f03062a0313cd0e32e6d827cc08d03b9f48db15220b5845c059998fb944beb");
	auto fake = identity(::getpid());
	EXPECT_THROW(verify_process(fake), Error);
	BindingLease lease([] { return true; });
	EXPECT_FALSE(lease.active());
	lease.activate();
	EXPECT_TRUE(lease.active());
	const auto later = BindingLease::Clock::now() + 91s;
	EXPECT_EQ(lease.remaining(later), 0u);
	EXPECT_FALSE(lease.renew(later));
	lease.revoke();
	EXPECT_FALSE(lease.active());
	EXPECT_FALSE(lease.renew(BindingLease::Clock::now()));
	bool same_process = true;
	BindingLease moved([&] { return same_process; });
	moved.activate();
	same_process = false;
	EXPECT_FALSE(moved.active());
	same_process = true;
	EXPECT_FALSE(moved.active());
	EXPECT_FALSE(moved.renew(BindingLease::Clock::now()));
}

TEST(Bindings, SharedFilterRequiresAttributableKernelSources) {
	using linux_source::ProbePool;
	EXPECT_TRUE(ProbePool::compatible({}));
	EXPECT_TRUE(ProbePool::compatible(std::vector<std::string>{"sched_detail", "futex_sync", "vm_fault"}));
	for (const auto* name : {"pthread_sync", "block_io", "irq_activity", "gpu_uvm", "unknown"})
		EXPECT_FALSE(ProbePool::compatible(std::vector<std::string>{"sched_detail", name})) << name;
}

class Session final : public DynamicSession {
public:
	explicit Session(std::atomic<int>& stops) : stops_(stops) {}
	uint64_t backlog_bytes() const override { return 7; }
	void stop() noexcept override { ++stops_; }

private:
	std::atomic<int>& stops_;
};

class BindingSets : public ::testing::Test {
protected:
	void SetUp() override {
		auto cfg = binding_config();
		cfg.activation = {10000, 3, std::string(64, 'a')};
		cfg.allowed_probes.push_back("pthread_lock");
		cfg.socket_dir = tmp / "jobs";
		control = std::make_unique<ControlServer>(
		        cfg, "gpu-node", tmp.path(), nullptr,
		        [this](const SessionOptions& opts) {
			        if (opts.target_pid == 125) {
				        starting.set_value();
				        resume.get_future().wait_for(5s);
			        }
			        std::lock_guard lock(mutex);
			        sessions.push_back(opts);
			        return std::make_unique<Session>(stops);
		        },
		        log::make(audit, log::Format::json, log::Level::info), policy::SessionResources{}, 16 << 20,
		        [this](const BindingIdentity& target) {
			        return [this, target] {
				        return target.process_birth == 1000000 && target.target_pid != exited.load();
			        };
		        });
		control->routes(server);
		const auto port = server.bind_to_any_port("127.0.0.1");
		ASSERT_GT(port, 0);
		listener = std::jthread([this] { server.listen_after_bind(); });
		server.wait_until_ready();
		base = "http://127.0.0.1:" + std::to_string(port);
		httplib::Client client(base);
		client.set_connection_timeout(900ms);
		auto result = client.Get("/api/v2/control/status", headers);
		ASSERT_TRUE(result);
		ASSERT_EQ(result->status, 200);
		auto status = Json::parse(result->body);
		instance = status.at("agent_instance");
		EXPECT_EQ(status.at("effective_limits").at("lease_seconds"), 90);
		EXPECT_EQ(status.at("effective_limits").at("recovery_bytes_per_second"), 10000);
		EXPECT_EQ(status.at("effective_limits").at("permit_topology_version"), 3);
		EXPECT_EQ(status.at("permit_scope_digest"), std::string(64, 'a'));
		EXPECT_EQ(status.at("node_uid"), "node-uid");
		EXPECT_EQ(status.at("config_digest").get<std::string>().size(), 64u);
	}

	void TearDown() override {
		server.stop();
		if (listener.joinable())
			listener.join();
		control.reset();
	}

	Json bind(uint32_t pid, uint64_t request = 1, uint64_t generation = 1) const {
		auto target = identity(pid);
		auto entry = command(pid, request, generation);
		entry.update(Json{{"tenant", target.tenant},
		                  {"cluster_uid", target.cluster_uid},
		                  {"job_id", target.job_id},
		                  {"attempt_id", target.attempt_id},
		                  {"node_uid", target.node_uid},
		                  {"target_pid", pid},
		                  {"pod_uid", target.pod_uid},
		                  {"container_id", target.container_id},
		                  {"process_birth", target.process_birth},
		                  {"pid_namespace", target.pid_namespace},
		                  {"sdk_socket", tmp / ("jobs/job/events." + std::to_string(pid) + ".sock")},
		                  {"allowed_probes", {"sched_detail"}}});
		return entry;
	}

	Json send(const std::string& op, Json entries) const {
		httplib::Client client(base);
		client.set_connection_timeout(900ms);
		auto response = client.Post("/api/v2/control/" + op, headers,
		                            Json{{"agent_instance", instance}, {"entries", std::move(entries)}}.dump(),
		                            "application/json");
		if (!response || response->status != 200)
			throw Error(response ? response->body : "request failed");
		return Json::parse(response->body).at("entries");
	}

	testing::TempDir tmp;
	httplib::Headers headers{{"Authorization", "Bearer operator"}};
	std::string base, instance;
	std::atomic<uint32_t> exited{0};
	std::atomic<int> stops{0};
	std::mutex mutex;
	std::promise<void> starting, resume;
	std::vector<SessionOptions> sessions;
	std::ostringstream audit;
	std::unique_ptr<ControlServer> control;
	httplib::Server server;
	std::jthread listener;
};

TEST_F(BindingSets, MultiPodIsolationAndGenerationFences) {
	auto batch = send("bind", {bind(100), bind(104), bind(105)});
	EXPECT_EQ(batch[0]["status"], "ACTIVE") << batch;
	EXPECT_EQ(batch[1]["status"], "ACTIVE");
	EXPECT_EQ(batch[2]["error"], "session_budget");
	EXPECT_EQ(control->active_session_count(), 2u);
	EXPECT_EQ(send("bind", {bind(100)})[0]["status"], "ACTIVE");
	{
		std::lock_guard lock(mutex);
		ASSERT_EQ(sessions.size(), 2u);
		EXPECT_EQ(sessions[0].job_id, sessions[1].job_id);
		EXPECT_EQ(sessions[0].binding_id, identity(100).digest());
		EXPECT_EQ(sessions[0].attempt_id, identity(100).attempt_id);
		EXPECT_EQ(sessions[0].generation, 1u);
		EXPECT_EQ(sessions[0].process_birth, identity(100).process_birth);
		EXPECT_NE(sessions[0].partition, sessions[1].partition);
		EXPECT_NE(sessions[0].sdk_socket, sessions[1].sdk_socket);
		EXPECT_EQ(sessions[0].sdk_peer_pid, 100u);
		EXPECT_EQ(sessions[1].sdk_peer_pid, 104u);
		ASSERT_TRUE(sessions[0].probe_pool);
		EXPECT_EQ(sessions[0].probe_pool, sessions[1].probe_pool);
	}
	httplib::Client legacy(base);
	legacy.set_connection_timeout(900ms);
	auto removed = legacy.Delete("/api/v1/control/sessions/job", headers);
	ASSERT_TRUE(removed);
	EXPECT_EQ(removed->status, 404);
	EXPECT_EQ(stops, 0);
	auto update = bind(100, 2);
	update["events_per_second"] = 100;
	EXPECT_EQ(send("bind", {update})[0]["error"], "policy_conflict");
	for (int i = 0; i < 2; ++i)
		EXPECT_EQ(send("renew", {command(100, 2)})[0]["status"], "ACTIVE");
	EXPECT_EQ(send("unbind", {command(100, 2)})[0]["error"], "request_conflict");
	auto wrong = command(100, 3);
	wrong["controller_uid"] = "other";
	EXPECT_EQ(send("unbind", {wrong})[0]["error"], "generation_conflict");
	EXPECT_EQ(send("unbind", {command(100, 3, 2)})[0]["error"], "generation_conflict");
	for (int i = 0; i < 2; ++i)
		EXPECT_EQ(send("unbind", {command(100, 3)})[0]["status"], "CLOSED");
	EXPECT_EQ(stops, 1);
	EXPECT_EQ(send("bind", {bind(100, 4)})[0]["status"], "CLOSED");
	EXPECT_EQ(send("bind", {bind(100, 5, 2)})[0]["status"], "ACTIVE");
	EXPECT_EQ(send("unbind", {command(100, 6)})[0]["error"], "generation_conflict");
	exited = 100;
	auto renewed = send("renew", {command(100, 7, 2), command(104, 7)});
	EXPECT_EQ(renewed[0]["status"], "CLOSED");
	EXPECT_EQ(renewed[1]["status"], "ACTIVE");
	EXPECT_EQ(stops, 2);
	EXPECT_EQ(control->active_session_count(), 1u);
}

TEST_F(BindingSets, EightRanksKeepIndependentLeasesWhenOnePodRestarts) {
	Json entries = Json::array();
	for (unsigned pid = 100; pid < 108; ++pid) {
		auto entry = bind(pid);
		entry["events_per_second"] = 1000;
		entries.push_back(std::move(entry));
	}
	auto other = bind(108);
	other["events_per_second"] = 1000;
	other["allowed_probes"] = {"pthread_lock"};
	entries.push_back(other);
	auto foreign = bind(109);
	foreign["tenant"] = "other";
	entries.push_back(foreign);
	auto replies = send("bind", entries);
	ASSERT_EQ(replies.size(), 10u);
	for (unsigned i = 0; i < 9; ++i)
		ASSERT_EQ(replies[i]["status"], "ACTIVE") << replies[i];
	EXPECT_EQ(replies[9]["status"], "ERROR");
	ASSERT_EQ(control->active_session_count(), 9U);
	ASSERT_EQ(send("unbind", {command(100, 2), command(101, 2), command(102, 2), command(103, 2)}).size(), 4u);
	EXPECT_EQ(control->active_session_count(), 5U);
	auto restart = bind(100, 3, 2);
	restart["events_per_second"] = 1000;
	ASSERT_EQ(send("bind", {restart})[0]["status"], "ACTIVE");
	EXPECT_EQ(send("unbind", {command(100, 4, 1)})[0]["error"], "generation_conflict");
	std::lock_guard lock(mutex);
	ASSERT_EQ(sessions.size(), 10U);
	ASSERT_TRUE(sessions[0].probe_pool);
	for (unsigned i = 0; i < sessions.size(); ++i) {
		EXPECT_EQ(sessions[i].lease->active(), i >= 4);
		if (i == 8) {
			EXPECT_FALSE(sessions[i].probe_pool);
		} else {
			EXPECT_EQ(sessions[i].probe_pool, sessions[0].probe_pool);
		}
	}
}

TEST_F(BindingSets, VerifyEveryEntryAndBoundBodies) {
	httplib::Client client(base);
	client.set_connection_timeout(900ms);
	auto bad = client.Get("/api/v2/control/status");
	ASSERT_TRUE(bad);
	EXPECT_EQ(bad->status, 401);
	auto post = [&](const std::string& body) {
		auto reply = client.Post("/api/v2/control/bind", headers, body, "application/json");
		return reply ? reply->status : 0;
	};
	EXPECT_EQ(post(R"({"entries":[{}],"agent_instance":"stale"})"), 409);
	EXPECT_EQ(post(R"({"entries":[{}],"entries":[{}],"agent_instance":"stale"})"), 400);
	Json entries = Json::array();
	for (int i = 0; i < 65; ++i)
		entries.push_back(bind(100));
	EXPECT_EQ(post(Json{{"entries", entries}, {"agent_instance", instance}}.dump()), 400);
	EXPECT_EQ(post(std::string(binding_bytes_limit + 1, ' ')), 413);
	auto forged = bind(100);
	forged["tenant"] = "wrong";
	auto socket = bind(101);
	socket["sdk_socket"] = tmp / "jobs/job/events.100.sock";
	auto stale = bind(102);
	auto target = identity(102);
	target.process_birth = 123;
	stale["process_birth"] = 123;
	stale["binding_id"] = target.digest();
	auto batch = send("bind", {forged, socket, stale, bind(103)});
	EXPECT_EQ(batch[0]["status"], "ERROR");
	EXPECT_EQ(batch[1]["status"], "ERROR");
	EXPECT_EQ(batch[2]["error"], "target_identity");
	EXPECT_EQ(batch[3]["status"], "ACTIVE");
	EXPECT_EQ(control->active_session_count(), 1u);
}

TEST_F(BindingSets, PreparingSessionReservesCapacityAndRevokesOnClose) {
	auto pending = std::async(std::launch::async, [this] { return send("bind", {bind(125)}); });
	ASSERT_EQ(starting.get_future().wait_for(3s), std::future_status::ready);
	auto result = send("bind", {bind(125), bind(130), bind(135)});
	EXPECT_EQ(result[0]["error"], "busy");
	EXPECT_EQ(result[1]["status"], "ACTIVE");
	EXPECT_EQ(result[2]["error"], "session_budget");
	control->close();
	resume.set_value();
	EXPECT_EQ(pending.get()[0]["error"], "shutting_down");
	EXPECT_EQ(stops, 2);
	EXPECT_EQ(control->active_session_count(), 0u);
}

}  // namespace
}  // namespace etrace::agent
