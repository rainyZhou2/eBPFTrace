#include <gtest/gtest.h>
#include <linux/futex.h>
#include <sys/eventfd.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <thread>

#include "agent/source/linux/source.h"

namespace etrace::agent::linux_source {
namespace {
using namespace std::chrono_literals;
namespace v1 = causality::v1;

class Capture final : public causality::IEventSink {
public:
	std::vector<v1::Event> events;
	causality::Status emit(v1::Event e) override {
		if (events.size() >= 20000) {
			return causality::Status::BudgetExhausted("full");
		}
		events.push_back(std::move(e));
		return causality::Status::Ok();
	}
	causality::Status flush(std::stop_token) override { return causality::Status::Ok(); }
};

int exercise_mutex() {
	pthread_mutex_t mutex;
	if (pthread_mutex_init(&mutex, nullptr) || pthread_mutex_lock(&mutex))
		return 1;
	int result = 0;
	std::jthread waiter([&] {
		if (pthread_mutex_lock(&mutex) || pthread_mutex_unlock(&mutex))
			result = 2;
	});
	std::this_thread::sleep_for(100ms);
	if (pthread_mutex_unlock(&mutex))
		return 3;
	waiter.join();
	if (result || pthread_mutex_destroy(&mutex))
		return 4;
	int value = 0;
	timespec timeout{0, 5000000};
	return syscall(SYS_futex, &value, FUTEX_WAIT_PRIVATE, 0, &timeout, nullptr, 0) == -1 && errno == ETIMEDOUT ? 0
	                                                                                                           : 5;
}

class Workload {
public:
	Workload() {
		if (start_ < 0)
			return;
		pid_ = fork();
		if (pid_ == 0) {
			alarm(10);
			eventfd_t token;
			_exit(eventfd_read(start_, &token) ? 6 : exercise_mutex());
		}
	}
	~Workload() {
		if (pid_ > 0) {
			kill(pid_, SIGKILL);
			while (waitpid(pid_, nullptr, 0) == -1 && errno == EINTR) {
			}
		}
		if (start_ >= 0)
			close(start_);
	}
	Workload(const Workload&) = delete;
	Workload& operator=(const Workload&) = delete;
	pid_t pid() const { return pid_; }
	int run() {
		if (eventfd_write(start_, 1))
			return -1;
		int status;
		pid_t rc;
		do {
			rc = waitpid(pid_, &status, 0);
		} while (rc == -1 && errno == EINTR);
		if (rc != pid_)
			return -1;
		pid_ = -1;
		return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
	}

private:
	int start_ = eventfd(0, EFD_CLOEXEC);
	pid_t pid_ = -1;
};

TEST(LinuxKernel, CollectsRealDispatchFutexAndMutexWithScopedProbes) {
	if (geteuid() != 0 || !std::filesystem::exists("/sys/kernel/btf/vmlinux")) {
		GTEST_SKIP() << "requires kernel BTF, root and host PID namespace";
	}
	Workload workload;
	const auto target = workload.pid();
	ASSERT_GT(target, 0);
	std::ifstream stat("/proc/" + std::to_string(target) + "/stat");
	std::string line;
	ASSERT_TRUE(std::getline(stat, line));
	Capture sink;
	Source source(target);
	auto status = source.start({.host_id = "test", .job_id = "job", .max_events_per_second = 20000}, sink);
	ASSERT_TRUE(status.ok()) << status.message;
	auto capabilities = source.capabilities();
	std::vector<std::string> selected;
	for (auto& cap : capabilities.sources) {
		if (cap.configurable()) {
			selected.push_back(cap.name());
		} else if (!cap.active()) {
			std::cerr << cap.name() << " unavailable " << cap.unavailable_reason() << '\n';
		}
	}
	EXPECT_EQ(source.reconfigure({.policy_epoch = 1, .enabled_sources = {"unknown"}}).code,
	          causality::StatusCode::invalid_argument);
	status = source.reconfigure({.policy_epoch = 1, .enabled_sources = selected, .max_events_per_second = 20000});
	ASSERT_TRUE(status.ok()) << status.message;
	ASSERT_EQ(workload.run(), 0);
	std::this_thread::sleep_for(150ms);
	EXPECT_TRUE(source.reconfigure({.policy_epoch = 2, .enabled_sources = {}}).ok());
	for (const auto& cap : source.capabilities().sources) {
		if (cap.configurable()) {
			EXPECT_FALSE(cap.active());
		}
	}
	source.stop();
	std::istringstream fields(line.substr(line.rfind(')') + 1));
	std::string field;
	for (int i = 3; i <= 22; ++i)
		ASSERT_TRUE(fields >> field);
	const auto generation = std::stoull(field) * 1000000000ULL / sysconf(_SC_CLK_TCK);
	for (const auto& event : sink.events) {
		if (event.has_gap())
			ADD_FAILURE() << event.id().source_instance() << " " << event.gap().reason();
	}
	const auto id = std::to_string(target) + ":" + std::to_string(target);
	EXPECT_TRUE(std::ranges::any_of(sink.events, [&](auto& e) {
		return e.actor().opaque_id() == id && e.actor().generation() == generation && !e.actor().partial();
	}));
	EXPECT_TRUE(std::ranges::any_of(sink.events, [](auto& e) { return e.execution().kind() == v1::CPU_RUNNABLE; }));
	EXPECT_TRUE(std::ranges::any_of(sink.events,
	                                [](auto& e) { return e.wait().completion_relation() == v1::SCHED_WAKE; }));
	EXPECT_TRUE(std::ranges::any_of(sink.events, [](auto& e) { return e.wait().outcome() == v1::TIMED_OUT; }));
	if (std::ranges::find(selected, "pthread_lock") != selected.end()) {
		EXPECT_TRUE(std::ranges::any_of(
		        sink.events, [](auto& e) { return e.wait().completion_relation() == v1::LOCK_RELEASE; }));
	}
}

TEST(LinuxKernel, ProbeTtlReturnsToBaselineAndRefusesStalePolicy) {
	if (geteuid() != 0 || !std::filesystem::exists("/sys/kernel/btf/vmlinux")) {
		GTEST_SKIP() << "requires kernel BTF, root and host PID namespace";
	}
	Capture sink;
	Source source(getpid());
	auto status = source.start({.host_id = "test", .job_id = "job"}, sink);
	ASSERT_TRUE(status.ok()) << status.message;
	auto active = [&] {
		auto caps = source.capabilities();
		return std::ranges::any_of(caps.sources,
		                           [](const auto& c) { return c.name() == "futex_sync" && c.active(); });
	};
	ASSERT_FALSE(active());
	ASSERT_TRUE(source.reconfigure({.policy_epoch = 5, .enabled_sources = {"futex_sync"}, .ttl_seconds = 1}).ok());
	ASSERT_TRUE(active());
	EXPECT_EQ(source.reconfigure({.policy_epoch = 4}).code, causality::StatusCode::conflict);
	for (unsigned i = 0; i < 60 && active(); ++i)
		std::this_thread::sleep_for(50ms);
	EXPECT_FALSE(active());
	EXPECT_EQ(source.reconfigure({.policy_epoch = 5, .enabled_sources = {"futex_sync"}}).code,
	          causality::StatusCode::conflict);
	std::jthread observer([&] {
		for (int i = 0; i < 16; ++i)
			EXPECT_FALSE(source.capabilities().sources.empty());
	});
	std::jthread concurrent([&] { source.stop(); });
	source.stop();
	concurrent.join();
	EXPECT_FALSE(source.reconfigure({.policy_epoch = 6}).ok());
}

}  // namespace
}  // namespace etrace::agent::linux_source
