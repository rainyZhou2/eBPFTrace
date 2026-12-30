#include <gtest/gtest.h>

#include <unistd.h>
#include <atomic>
#include <fstream>
#include <sstream>
#include <thread>

#include <nlohmann/json.hpp>

#include "agent/policy/capture.h"
#include "agent/source/process_scope.h"
#include "analysis/probe_plan.h"
#include "app/agent.h"
#include "app/local_agent.h"
#include "capture/local_plan.h"
#include "platform/digest.h"
#include "recorder_fixture.h"

namespace etrace::capture {
namespace {
namespace fs = std::filesystem;
namespace io = recorder::io;
namespace v1 = causality::v1;
using namespace std::chrono;
using Json = nlohmann::json;

class StaticGrant : public recorder::test::RecorderFixture {
public:
	LocalConfig config;
	Json grant;
	steady_clock::time_point start{10s};

	void SetUp() override {
		RecorderFixture::SetUp();
		config.tenant = "lab";
		config.host_id = "node-a";
		config.facts.job_id = "train-42.1";
		config.facts.target_pid = 200;
		config.facts.max_rss_bytes = 100;
		config.facts.max_map_bytes = 20;
		config.facts.clock_mode = "file";
		config.facts.clock_error_ns = 500000;
		config.facts.clock_file = (dir / "clock.json").string();
		sync(95);
		config.host_budget.directory = dir.string();
		config.static_grant = {true, path.string(), "ops",     "west", "c1", "rack1",
		                       "a",  "binding",     {"power"}, 5,      34};
		grant = Json::parse(R"({
			"allocation_epoch":12,"authority":"ops","binding_generation":34,"binding_id":"binding",
			"boot_id":"boot-id","clock_error_ns":1000000,"cluster_uid":"c1","domains":["power"],
			"fence":12,"host_id":"node-a","job_attempt":"a","job_id":"train-42.1","max_ttl_seconds":20,
			"not_after_ns":125000000000,"not_before_ns":90000000000,"process_birth":82333,"rack":"rack1",
			"resource_vector":{"bpf_cpu_millis":100,"cpu_millis":250,"events_per_second":5000,
			"export_bytes_per_second":1,"map_bytes":20,"rss_bytes":100,"write_bytes_per_second":2097152},
			"schema":"etrace.static-grant/v1","site":"west","target_pid":200,"tenant":"lab","topology_version":5})");
	}

	void sync(int64_t timestamp) {
		io::replace(config.facts.clock_file, Json{{"source", "ptp"},
		                                          {"offset_ns", 100},
		                                          {"uncertainty_ns", 400},
		                                          {"observed_ns", unix_nano(from_unix(timestamp))}}
		                                             .dump());
	}

	void install() {
		auto row = grant;
		row["grant_id"] = sha256_hex(grant.dump());
		io::replace(path, row.dump() + "\n");
	}

	PermitWindow consume(int64_t second = 100) {
		StaticGrantGate gate(config, "boot-id", "82333");
		return gate.consume(30s, 0, INT64_MAX, from_unix(second), start);
	}
};

TEST_F(StaticGrant, RemoteAgentsOptIntoTheSameAuthorityExplicitly) {
	const auto raw = R"({"plan_permits":{"directory":"/run/etrace/grants","tenant":"lab",
		"authority":"ops","site":"west","cluster_uid":"c1","rack":"rack1",
		"domains":["power"],"topology_version":5,"resident_binding":"binding",
		"resident_generation":34,"resident_attempt":"a"}})";
	app::agent::Config agent;
	etrace::config::Fields fields(etrace::config::parse_text(raw), "");
	app::agent::decode_fields(fields, agent);
	EXPECT_NO_THROW(fields.done());
	auto& permits = agent.plan_permits;
	ASSERT_TRUE(permits.enabled);
	ASSERT_NO_THROW(permits.validate(true));
	EXPECT_THROW(permits.validate(false), Error);
	permits.resident.id = "../other";
	EXPECT_THROW(permits.validate(true), Error);
	permits.resident = {};
	ASSERT_NO_THROW(permits.validate(false));
	EXPECT_THROW(permits.validate(true), Error);
}

TEST_F(StaticGrant, RemoteBindsActualProcessSharesSpendAndHonorsWithdrawal) {
	path = dir / "binding.json";
	const auto pid = ::getpid();
	const auto birth = agent::birth_ns("/proc/" + std::to_string(pid));
	ASSERT_NE(birth, 0u);
	std::string boot;
	ASSERT_TRUE(std::ifstream("/proc/sys/kernel/random/boot_id") >> boot);
	auto& facts = config.facts;
	facts.target_pid = pid;
	facts.adaptive = true;
	facts.max_export_bytes_per_second = 2;
	grant["boot_id"] = boot;
	grant["target_pid"] = pid;
	grant["process_birth"] = birth;
	grant["not_before_ns"] = unix_nano(now() - 5s);
	grant["not_after_ns"] = unix_nano(now() + 30s);
	sync(unix_nano(now()) / 1000000000);
	install();
	PermitIssuer issuer{
	        {true, dir.string(), "lab", "ops", "west", "c1", "rack1", facts.clock_file, {"power"}, 5, {}},
	        config.host_id,
	        "/proc",
	        dir.string(),
	        2097152};
	PlanBinding binding{"binding", "a", 34, birth};
	EXPECT_THROW((void)issuer.bind(facts, {}), Error);
	EXPECT_THROW((void)issuer.bind(facts, {"binding", "a", 34, birth + 1}), Error);
	auto permit = issuer.bind(facts, binding);
	ASSERT_TRUE(permit);
	EXPECT_FALSE(permit->current());
	EXPECT_THROW(permit->acquire(30s), Error);
	grant["resource_vector"]["export_bytes_per_second"] = 2;
	install();
	const auto before = steady_clock::now();
	const auto deadline = permit->acquire(30s);
	EXPECT_GE(deadline, before + 20s);
	EXPECT_LE(deadline, steady_clock::now() + 20s);
	EXPECT_TRUE(permit->current());
	EXPECT_THROW(issuer.bind(facts, binding)->acquire(30s), Error);
	config.static_grant.file = path.string();
	StaticGrantGate local(config, boot, std::to_string(birth));
	EXPECT_THROW((void)local.consume(30s, 0, INT64_MAX, now(), before), Error);
	ASSERT_TRUE(fs::remove(path));
	EXPECT_FALSE(permit->current());
	facts.adaptive = false;
	EXPECT_FALSE(issuer.bind(facts, {}));
}

TEST_F(StaticGrant, OneShotAcrossRestartAndClockRollback) {
	install();
	auto window = consume();
	EXPECT_EQ(window.grant_id, "2d43d8739d53988945ad5c581f4e275c0de444e2ad4d9ed279805ba99de4c481");
	EXPECT_EQ(window.deadline, start + 20s);
	EXPECT_EQ(window.expires_ns, 120000000000);
	EXPECT_EQ(window.fence, 12u);
	EXPECT_THROW(consume(95), Error);
	grant["allocation_epoch"] = grant["fence"] = 13;
	install();
	EXPECT_THROW(consume(), Error);
	grant["not_before_ns"] = 130000000000;
	grant["not_after_ns"] = 160000000000;
	install();
	sync(149);
	auto next = consume(150);
	EXPECT_EQ(next.fence, 13u);
	EXPECT_EQ(next.deadline, start + 9s - 1ms);
}

TEST_F(StaticGrant, RejectsReplaysWithConcurrentOwners) {
	install();
	std::atomic<int> admitted{0};
	std::vector<std::jthread> threads;
	for (int i = 0; i < 8; ++i)
		threads.emplace_back([&] {
			for (int j = 0; j < 125; ++j) {
				try {
					consume();
					++admitted;
				} catch (const Error&) {
					continue;
				}
			}
		});
	threads.clear();
	EXPECT_EQ(admitted.load(), 1);
}

TEST_F(StaticGrant, IncompleteAuthorityScopeAndOverBudgetFailClosed) {
	EXPECT_THROW(consume(), Error);
	install();
	EXPECT_THROW(consume(90), Error);
	EXPECT_THROW(consume(122), Error);
	EXPECT_THROW(consume(125), Error);
	for (auto key : {"authority", "cluster_uid", "job_attempt", "site", "tenant", "job_id", "host_id", "rack",
	                 "boot_id", "binding_id"}) {
		const auto original = grant.at(key);
		grant[key] = "different";
		install();
		EXPECT_THROW(consume(), Error) << key;
		grant[key] = original;
	}
	for (auto key : {"target_pid", "process_birth", "binding_generation", "topology_version", "clock_error_ns"}) {
		const auto original = grant.at(key);
		grant[key] = 1;
		install();
		EXPECT_THROW(consume(), Error) << key;
		grant[key] = original;
	}
	for (auto key : {"events_per_second", "cpu_millis", "bpf_cpu_millis", "map_bytes", "rss_bytes",
	                 "write_bytes_per_second"}) {
		const auto original = grant["resource_vector"][key];
		grant["resource_vector"][key] = 1;
		install();
		EXPECT_THROW(consume(), Error) << key;
		grant["resource_vector"][key] = original;
	}
	install();
	fs::permissions(path, fs::perms::group_write, fs::perm_options::add);
	EXPECT_THROW(consume(), Error);
	install();
	EXPECT_NO_THROW(consume());
}

TEST_F(StaticGrant, FreezeOrReplacementWithdrawsWithoutRenewal) {
	install();
	auto permit = consume();
	StaticGrantGate gate(config, "boot-id", "82333");
	EXPECT_TRUE(gate.installed(permit.grant_id, from_unix(100)));
	EXPECT_FALSE(gate.installed(permit.grant_id, from_unix(126)));
	config.facts.kill_file = (dir / "freeze").string();
	io::replace(config.facts.kill_file, "stop");
	EXPECT_FALSE(gate.installed(permit.grant_id, from_unix(100)));
	io::remove(config.facts.kill_file);
	grant["tenant"] = "foreign";
	install();
	EXPECT_FALSE(gate.installed(permit.grant_id, from_unix(100)));
	io::remove(path);
	EXPECT_FALSE(gate.installed(permit.grant_id, from_unix(100)));
}

TEST_F(StaticGrant, SupervisedPermitRequiresAFreshPulseFromConfiguredLease) {
	config.static_grant.lease_uid = "lease-id";
	install();
	EXPECT_THROW(consume(), Error);
	auto pulse = [&](const std::string& uid, Duration ttl) {
		auto permit = grant;
		permit["grant_id"] = sha256_hex(grant.dump());
		const auto end = steady_clock::now() + ttl;
		io::replace(path,
		            Json{{"schema", "etrace.supervised-grant/v1"},
		                 {"lease_uid", uid},
		                 {"permit", permit},
		                 {"monotonic_deadline_ns", duration_cast<nanoseconds>(end.time_since_epoch()).count()}}
		                    .dump());
	};
	pulse("another-lease", 2s);
	EXPECT_THROW(consume(), Error);
	pulse("lease-id", 5s);
	EXPECT_THROW(consume(), Error);
	pulse("lease-id", -1s);
	EXPECT_THROW(consume(), Error);
	pulse("lease-id", 2s);
	auto permit = consume();
	StaticGrantGate gate(config, "boot-id", "82333");
	EXPECT_TRUE(gate.installed(permit.grant_id, from_unix(100)));
	pulse("lease-id", 2s);
	EXPECT_THROW(consume(), Error);
	pulse("lease-id", -1s);
	EXPECT_FALSE(gate.installed(permit.grant_id, from_unix(100)));
}

TEST_F(StaticGrant, StandaloneHasNoExternalDependency) {
	config.static_grant = {};
	const auto window = consume();
	EXPECT_EQ(window.deadline, start + 30s);
	EXPECT_EQ(window.fence, 1u);
	EXPECT_TRUE(window.grant_id.empty());
	EXPECT_FALSE(fs::exists(dir / "static-grant-state.json"));
}

TEST_F(StaticGrant, StandaloneChecksOwnershipAndLinksBeforeParsing) {
	const auto cfg = dir / "local.yaml";
	const auto alias = dir / "alias.yaml";
	auto check = [&](const fs::path& file) {
		std::ostringstream output, errors;
		return app::local_agent::run({"--local", "--config", file.string(), "--check-config"}, output, errors);
	};
	io::replace(cfg, R"(schema: etrace.local/v1
host_id: node-a
tenant: lab
state_dir: /var/lib/etrace/local
control: {socket: /run/etrace/agent.sock, allowed_uids: [0]}
causality: {job_id: job, target_pid: 200, linux_events: true}
)");
	EXPECT_EQ(check(cfg), 0);
	fs::permissions(cfg, fs::perms::group_write, fs::perm_options::add);
	EXPECT_EQ(check(cfg), 2);
	fs::permissions(cfg, fs::perms::group_write, fs::perm_options::remove);
	fs::permissions(dir, fs::perms::others_write, fs::perm_options::add);
	EXPECT_EQ(check(cfg), 2);
	fs::permissions(dir, fs::perms::others_write, fs::perm_options::remove);
	fs::create_symlink(cfg, alias);
	EXPECT_EQ(check(alias), 2);
	fs::remove(alias);
	fs::create_hard_link(cfg, alias);
	EXPECT_EQ(check(cfg), 2);
	fs::remove(alias);
	EXPECT_EQ(check(cfg), 0);
	io::replace(cfg, std::string((1 << 20) + 1, 'x'));
	EXPECT_EQ(check(cfg), 2);
}

TEST_F(StaticGrant, UnallocatedNodeCanStillPinAValidTrigger) {
	config.recorder.state_dir = dir;
	config.incident.enabled = true;
	config.incident.min_free_bytes = 1;
	config.facts.trigger_wait_ns = 1000;
	config.facts.auto_followups = true;
	recorder::History history(config.recorder, meta);
	LocalPlanStore plans(config, history, log::Logger::discard(), meta);
	agent::policy::Capture capture(1000, 0, false);
	agent::policy::HistoryRing ring(8);
	v1::FactBatch batch;
	batch.set_batch_id("alert");
	auto& e = *batch.add_events();
	e.set_provider("etrace-linux");
	e.set_host_id(config.host_id);
	e.set_job_id(config.facts.job_id);
	e.set_workload_class("train");
	e.mutable_id()->set_source_instance("linux");
	e.mutable_id()->set_sequence(1);
	auto stamp = unix_nano(now()) - 1000000;
	e.mutable_stamp()->set_domain("unix");
	e.mutable_stamp()->set_raw_ns(stamp);
	e.mutable_stamp()->set_normalized_ns(stamp);
	e.mutable_stamp()->set_calibration_epoch(1);
	auto& end = *e.mutable_wait()->mutable_end();
	end = e.stamp();
	end.set_raw_ns(stamp + 2000);
	end.set_normalized_ns(stamp + 2000);
	ASSERT_TRUE(capture.detect(batch, ring, stamp + 3000));
	plans.committed(batch);
	plans.committed(batch);
	EXPECT_EQ(plans.triggered(), 1u);
	EXPECT_EQ(history.stats().pins, 1u);
	plans.pressure(true);
	v1::PlanRequest req;
	req.set_host_id(config.host_id);
	req.set_job_id(config.facts.job_id);
	req.set_control_version(2);
	EXPECT_FALSE(plans.current(req).has_plan());
}
}  // namespace
}  // namespace etrace::capture
