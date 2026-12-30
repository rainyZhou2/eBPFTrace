#include <gtest/gtest.h>
#include <sys/stat.h>
#include <unistd.h>
#include <filesystem>
#include <thread>

#include <cstdlib>
#include "../../sdk/framework/publisher.h"
#include "agent/source/fact_pipeline.h"
#include "agent/source/process_scope.h"
#include "agent/source/sdk_socket.h"
#include "agent/source/time_sync.h"
#include "app/migrate.h"
#include "app/query.h"
#include "testutil.h"

namespace etrace::agent {
namespace {
TEST(SdkStreams, MissingFinalDataAndLostCloseHaveDifferentBounds) {
	SdkStreams sessions;
	auto now = SdkStreams::Clock::now();
	StreamPulse p{"instance", "etrace-nccl", 1};
	ASSERT_TRUE(sessions.pulse(p, 17, now).accepted);
	ASSERT_TRUE(sessions.accepts(p.source, p.provider, 17, 1));
	ASSERT_FALSE(sessions.accepts(p.source, p.provider, 18, 1));
	ASSERT_FALSE(sessions.received(p.source, 1));
	p.last = p.sent = p.pulse = 2;
	p.closed = true;
	const auto missing = sessions.pulse(p, 17, now);
	ASSERT_TRUE(missing.loss);
	EXPECT_FALSE(missing.closed);
	EXPECT_EQ(missing.loss->first, 2);
	EXPECT_EQ(missing.loss->last, 2);
	EXPECT_FALSE(sessions.pulse(p, 17, now).loss);
	EXPECT_FALSE(sessions.accepts(p.source, p.provider, 17, 3));
	StreamPulse idle{"quiet", "etrace-cupti", 1};
	ASSERT_TRUE(sessions.pulse(idle, 5, now).accepted);
	idle.pulse++;
	ASSERT_TRUE(sessions.pulse(idle, 5, now + 10s).accepted);
	EXPECT_TRUE(sessions.expire(now + 16s).empty());
	auto lost = sessions.expire(now + 25s);
	ASSERT_EQ(lost.size(), 1);
	EXPECT_EQ(lost[0].reason, "sdk_heartbeat_timeout");
	EXPECT_EQ(lost[0].first, 0);
	EXPECT_EQ(lost[0].last, 0);
	EXPECT_TRUE(sessions.expire(now + 50s).empty());
}

TEST(SdkStreams, ClosedEmptyStreamRequiresReceiptAndRestartCannotEraseLoss) {
	SdkStreams sessions;
	auto now = SdkStreams::Clock::now();
	StreamPulse p{"instance", "etrace-nccl", 1};
	EXPECT_FALSE(sessions.pulse(p, 9, now).empty);
	p.pulse++;
	p.closed = true;
	EXPECT_TRUE(sessions.pulse(p, 9, now).empty);
	EXPECT_FALSE(sessions.pulse(p, 9, now).empty);
	p.source = "new";
	p.last = p.sent = 7;
	const auto missed = sessions.pulse(p, 10, now);
	ASSERT_TRUE(missed.loss);
	EXPECT_EQ(missed.loss->reason, "sdk_open_missing");
	EXPECT_EQ(missed.loss->first, 0);
	EXPECT_EQ(missed.loss->last, 0);
	p.sent = p.last = 0;
	p.source = "orphan";
	EXPECT_FALSE(sessions.pulse(p, 10, now).empty);
	p.source = "restart";
	p.closed = false;
	p.sent = p.last = 0;
	ASSERT_TRUE(sessions.pulse(p, 11, now).accepted);
	auto gaps = sessions.expire(now, true);
	ASSERT_EQ(gaps.size(), 1);
	EXPECT_EQ(gaps[0].reason, "sdk_shutdown_without_close");
	EXPECT_EQ(gaps[0].source, "restart");
}

class ScopedEnv {
public:
	ScopedEnv(const char* key, const std::string& value) : key_(key) {
		if (auto* old = std::getenv(key))
			old_ = old;
		if (::setenv(key, value.c_str(), 1))
			throw Error("setenv");
	}
	~ScopedEnv() {
		if (old_)
			::setenv(key_, old_->c_str(), 1);
		else
			::unsetenv(key_);
	}

private:
	const char* key_;
	std::optional<std::string> old_;
};

class SdkReceiveBatch : public ::testing::TestWithParam<uint32_t> {};

TEST_P(SdkReceiveBatch, NativePublisherClosesOverRealDatagramSocket) {
	testing::TempDir tmp;
	const auto path = tmp / "events.sock";
	telemetry::Registry reg(false);
	FactPipeline pipeline({.host_id = "host", .job_id = "job"});
	SdkSocket receiver(path, "host", pipeline, reg, 0, 0, 0, "job");
	EXPECT_THROW(receiver.run({}, 0), Error);
	EXPECT_THROW(receiver.run({}, SdkSocket::max_receive_batch + 1), Error);
	const auto batch = GetParam();
	std::jthread run([&](std::stop_token stop) { receiver.run(stop, batch); });
	ScopedEnv socket("ETRACE_FACT_SOCKET", path);
	ScopedEnv job("ETRACE_JOB_ID", "job");
	ScopedEnv host("ETRACE_HOST_ID", "host");
	ScopedEnv clock("ETRACE_CLOCK_ERROR_NS", "1");
	sdk::Publisher publisher("etrace-nccl", true, "session");
	ASSERT_TRUE(publisher.receipts());
	EXPECT_FALSE(publisher.send({{"oversized", std::string(66000, 'x')}}, sdk::unix_ns()));
	ASSERT_TRUE(publisher.pulse(true));
	ASSERT_TRUE(publisher.pulse(true));
	std::vector<causality::v1::FactBatch> data;
	for (int i = 0; i < 100 && data.empty(); ++i) {
		pipeline.flush({});
		data = pipeline.drain_batches(unix_nano(now()));
		if (data.empty())
			std::this_thread::sleep_for(5ms);
	}
	ASSERT_EQ(data.size(), 1u);
	ASSERT_EQ(data.front().events_size(), 1);
	const auto& gap = data.front().events(0).gap();
	EXPECT_EQ(gap.affected_source(), "session");
	EXPECT_EQ(gap.first_missing(), 1u);
	EXPECT_EQ(gap.last_missing(), 1u);
	EXPECT_FALSE(gap.has_first_time_ns());
	EXPECT_FALSE(gap.has_last_time_ns());
}

INSTANTIATE_TEST_SUITE_P(SdkStreams, SdkReceiveBatch, ::testing::Values(1, 8, 16));

TEST(FleetIdentity, RequiresBothPodAndFullContainerIdentity) {
	const std::string uid = "737f8ab0-b6a8-4e11-97b1-07dd2393869c";
	const std::string id(64, 'a');
	const auto path = "0::/kubepods.slice/kubepods-pod737f8ab0_b6a8_4e11_97b1_07dd2393869c.slice/cri-containerd-" +
	                  id + ".scope\n";
	EXPECT_TRUE(matches_pod_cgroup(path, uid, "containerd://" + id));
	EXPECT_TRUE(matches_pod_cgroup("0::/kubepods/pod" + uid + "/" + id, uid, "cri-o://" + id));
	EXPECT_FALSE(matches_pod_cgroup(path, uid, "containerd://" + id.substr(0, 12)));
	EXPECT_FALSE(matches_pod_cgroup(path, uid, "containerd://" + std::string(64, 'b')));
	EXPECT_FALSE(matches_pod_cgroup(path, "0" + uid.substr(1), "containerd://" + id));
}

TEST(ClockEvidence, RejectsSymlinkUnsafeModeFutureAndExpiredSamples) {
	testing::TempDir tmp;
	const auto path = tmp / "time";
	testing::write_file(path, R"({"source":"ptp","observed_ns":100,"uncertainty_ns":5,"offset_ns":1})");
	ASSERT_TRUE(read_sync("file", path, 100).synced);
	EXPECT_FALSE(read_sync("file", path, 99).synced);
	EXPECT_FALSE(read_sync("file", path, 30000000101).synced);
	std::filesystem::create_symlink(path, tmp / "alias");
	EXPECT_FALSE(read_sync("file", tmp / "alias", 100).synced);
	ASSERT_EQ(::chmod(path.c_str(), 0660), 0);
	EXPECT_FALSE(read_sync("file", path, 100).synced);
	if (::geteuid() == 0) {
		ASSERT_EQ(::chmod(path.c_str(), 0644), 0);
		ASSERT_EQ(::chown(path.c_str(), 65534, 65534), 0);
		EXPECT_FALSE(read_sync("file", path, 100).synced);
	}
}

TEST(FleetCredentials, RejectsUnexpectedTenantAndGlobalTokensInMountedPolicy) {
	testing::TempDir tmp;
	const auto path = tmp / "scopes";
	auto load = [&](const std::string& data) {
		testing::write_file(path, data);
		return config::parse<app::query::Config>(
		        "scoped_token_files: [" + path +
		        "]\ncausality_tenant: a\nhttp: {tls: {enabled: true, cert_file: /cert, key_file: "
		        "/key}}\nstorage: {driver: clickhouse, options: {addrs: [ch], causality_enabled: true}}");
	};
	EXPECT_NO_THROW(load("scoped_tokens: [{token: ro, tenant: a, jobs: [job]}]"));
	for (const auto* invalid :
	     {"scoped_tokens: [{token: ro, tenant: b, jobs: [job]}]",
	      "scoped_tokens: [{token: ro, tenant: a, jobs: [other, job]}]",
	      "scoped_tokens: [{token: ro, tenant: a, authorized_jobs: [job]}]",
	      "scoped_tokens: [{token: ro, tenant: a, jobs: [job], read_only: false, read_only: true}]",
	      "scoped_tokens: [{token: ro, jobs: [job]}]", "tokens: [root]", "{}"})
		EXPECT_THROW(load(invalid), Error);
}

TEST(FleetMigration, RejectsMissingBackupForRetentionChange) {
	const std::string change =
	        "storage: {driver: clickhouse, options: {addrs: [db], username: test, password: local, "
	        "update_causal_ttl: true}}";
	EXPECT_THROW(config::parse<app::migrate::Config>(""), Error);
	EXPECT_THROW(config::parse<app::migrate::Config>(change), Error);
	EXPECT_NO_THROW(config::parse<app::migrate::Config>(change + "\nbackup_ref: checkpoint-17"));
}
}  // namespace
}  // namespace etrace::agent
