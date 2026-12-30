#include <gtest/gtest.h>

#include <fcntl.h>
#include <poll.h>
#include <sys/file.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <barrier>
#include <filesystem>
#include <optional>
#include <thread>

#include "agent/policy/host_budget.h"
#include "testutil.h"

namespace etrace::agent::policy {
namespace {
HostResources units(uint64_t n) {
	return {{n, n, n, n, n, n}, n};
}

TEST(HostBudget, FixedCostsAndConservativeMeasurements) {
	testing::TempDir root;
	HostBudgetConfig cfg{root.path(), units(100), units(10), units(5), units(3)};
	{
		HostBudget a(cfg, "job-1/boot/pid-1/birth-1", units(40));
		EXPECT_THROW(HostBudget(cfg, "job-1/boot/pid-1/birth-1", units(1)), Error);
		HostBudget b(cfg, "job-2", units(39));
		auto usage = a.observe(units(20));
		EXPECT_EQ(usage.holders, 2u);
		EXPECT_FALSE(usage.limited);
		EXPECT_EQ(usage.committed.cpu_millis, 100u);
		EXPECT_THROW(HostBudget(cfg, "job-3", units(1)), Error);
		HostResources observed{};
		observed.write_bytes_per_second = 44;
		EXPECT_TRUE(a.observe(observed).limited);
		auto overloaded = b.observe({});
		EXPECT_EQ(overloaded.committed.write_bytes_per_second, 101u);
		EXPECT_EQ(overloaded.committed.map_bytes, 100u);
		EXPECT_TRUE(overloaded.limited);
		EXPECT_EQ(overloaded.bottleneck, "write_bytes_per_second");
		EXPECT_EQ(overloaded.samples, 1u);
		EXPECT_DOUBLE_EQ(overloaded.mean_10s, 1.01);
		EXPECT_DOUBLE_EQ(overloaded.mean_60s, 1.01);
		EXPECT_FALSE(a.observe({}).limited);
	}
	EXPECT_TRUE(std::filesystem::is_empty(root.path()));
}

TEST(HostBudget, DecodesAllLimitsAndBoundsDirectoryLockWait) {
	testing::TempDir root;
	const std::string payload =
	        "directory: " + root.path() +
	        "\n"
	        "capacity: {events_per_second: 100, export_bytes_per_second: 200, cpu_millis: 50, bpf_cpu_millis: 20, "
	        "rss_bytes: 256, map_bytes: 64, write_bytes_per_second: 1000}\n"
	        "fixed: {events_per_second: 3}\nbase: {cpu_millis: 5}";
	HostBudgetConfig cfg;
	config::decode(config::parse_text(payload), cfg, "host_budget");
	EXPECT_EQ(cfg.capacity.write_bytes_per_second, 1000u);
	EXPECT_EQ(cfg.fixed.events_per_second, 3u);
	EXPECT_EQ(cfg.base.cpu_millis, 5u);
	struct Lock {
		int fd;
		~Lock() {
			if (fd >= 0)
				::close(fd);
		}
	} held{::open(root.path().c_str(), O_DIRECTORY | O_CLOEXEC | O_RDONLY)};
	ASSERT_GE(held.fd, 0);
	ASSERT_EQ(::flock(held.fd, LOCK_EX | LOCK_NB), 0);
	EXPECT_THROW(HostBudget(cfg, "job", units(10)), Error);
	ASSERT_EQ(::flock(held.fd, LOCK_UN), 0);
	HostBudget available(cfg, "job", units(10));
	EXPECT_EQ(available.observe({}).committed.cpu_millis, 15u);
}

TEST(HostBudget, RejectsPartialMismatchedAndOverflowingPolicies) {
	testing::TempDir root;
	HostBudgetConfig cfg{root.path(), units(100)};
	auto invalid = cfg;
	invalid.capacity.cpu_millis = 0;
	EXPECT_THROW(invalid.validate(), Error);
	invalid = cfg;
	invalid.capacity.write_bytes_per_second = UINT64_MAX;
	EXPECT_THROW(invalid.validate(), Error);
	invalid = cfg;
	invalid.fixed = units(UINT64_MAX - 3);
	invalid.reserve = units(5);
	EXPECT_THROW(invalid.validate(), Error);
	HostBudget first(cfg, "first", units(1));
	invalid = cfg;
	invalid.reserve.rss_bytes = 1;
	EXPECT_THROW(HostBudget(invalid, "second", units(1)), Error);
	invalid = cfg;
	invalid.capacity.write_bytes_per_second = 110;
	EXPECT_THROW(HostBudget(invalid, "second", units(1)), Error);
	EXPECT_EQ(first.observe({}).holders, 1u);
	auto observed = units(UINT64_MAX - 2);
	EXPECT_TRUE(first.observe(observed).limited);
	EXPECT_THROW(HostBudget(cfg, "second", units(4)), Error);
}

TEST(HostBudget, RejectsUnsafeOrCorruptState) {
	testing::TempDir root;
	const auto path = root / "state";
	std::filesystem::create_directory(path);
	HostBudgetConfig cfg{path, units(100)};
	ASSERT_EQ(::chmod(path.c_str(), 0750), 0);
	EXPECT_THROW(HostBudget(cfg, "job", units(1)), Error);
	ASSERT_EQ(::chmod(path.c_str(), 0700), 0);
	std::filesystem::create_directory_symlink(path, root / "alias");
	auto alias = cfg;
	alias.directory = root / "alias";
	EXPECT_THROW(HostBudget(alias, "job", units(1)), Error);
	HostBudget active(cfg, "job", units(1));
	for (auto& item : std::filesystem::directory_iterator(path))
		if (item.path().extension() == ".lease")
			testing::write_file(item.path(), "truncated");
	EXPECT_THROW(HostBudget(cfg, "job-2", units(2)), Error);
	EXPECT_THROW(static_cast<void>(active.observe({})), Error);
}

TEST(HostBudget, SerializesConcurrentAdmissions) {
	testing::TempDir root;
	HostBudgetConfig cfg{root.path(), units(100)};
	std::atomic<int> admitted = 0;
	std::barrier barrier(8);
	std::vector<std::jthread> workers;
	for (int i = 0; i < 8; ++i) {
		workers.emplace_back([&, i] {
			std::optional<HostBudget> owned;
			barrier.arrive_and_wait();
			try {
				owned.emplace(cfg, std::to_string(i), units(50));
				++admitted;
			} catch (const Error& e) {
				EXPECT_NE(std::string_view(e.what()).find("exceeded"), std::string_view::npos);
			}
			barrier.arrive_and_wait();
		});
	}
	workers.clear();
	EXPECT_EQ(admitted, 2);
	EXPECT_TRUE(std::filesystem::is_empty(root.path()));
}

TEST(HostBudget, ForkDoesNotTransferAuthorityAndKillReclaimsBudget) {
	testing::TempDir root;
	HostBudgetConfig cfg{root.path(), units(100)};
	std::optional<HostBudget> parent(std::in_place, cfg, "parent", units(60));
	int sockets[2];
	ASSERT_EQ(::socketpair(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC, 0, sockets), 0);
	const pid_t child = ::fork();
	if (child == 0) {
		::close(sockets[0]);
		try {
			static_cast<void>(parent->observe({}));
			::_exit(1);
		} catch (const Error&) {
		}
		parent.reset();
		try {
			HostBudget excessive(cfg, "unexpected", units(41));
			::_exit(2);
		} catch (const Error&) {
		}
		try {
			HostBudget owned(cfg, "child", units(40));
			if (owned.observe({}).holders != 2 || ::send(sockets[1], "R", 1, MSG_NOSIGNAL) != 1)
				::_exit(3);
			char done;
			pollfd end{sockets[1], POLLIN, 0};
			if (::poll(&end, 1, 5000) > 0)
				static_cast<void>(::recv(sockets[1], &done, 1, 0));
			::_exit(0);
		} catch (const Error&) {
			::_exit(4);
		}
	}
	::close(sockets[1]);
	struct Guard {
		int fd;
		pid_t pid;
		~Guard() {
			::close(fd);
			if (pid > 0) {
				::kill(pid, SIGKILL);
				::waitpid(pid, nullptr, 0);
			}
		}
	} process{sockets[0], child};
	ASSERT_GT(child, 0);
	pollfd ready{process.fd, POLLIN, 0};
	ASSERT_GT(::poll(&ready, 1, 3000), 0);
	char response = 0;
	ASSERT_EQ(::recv(process.fd, &response, 1, 0), 1);
	ASSERT_EQ(response, 'R');
	EXPECT_EQ(parent->observe({}).holders, 2u);
	EXPECT_THROW(HostBudget(cfg, "extra", units(1)), Error);
	ASSERT_EQ(::kill(child, SIGKILL), 0);
	int status = 0;
	ASSERT_EQ(::waitpid(child, &status, 0), child);
	process.pid = -1;
	ASSERT_TRUE(WIFSIGNALED(status));
	EXPECT_EQ(parent->observe({}).holders, 1u);
	{
		HostBudget reused(cfg, "child", units(40));
		EXPECT_FALSE(reused.observe({}).limited);
	}
	parent.reset();
	EXPECT_TRUE(std::filesystem::is_empty(root.path()));
}

}  // namespace
}  // namespace etrace::agent::policy
