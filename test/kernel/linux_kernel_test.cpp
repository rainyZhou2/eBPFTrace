#include <fcntl.h>
#include <gtest/gtest.h>
#include <linux/futex.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/eventfd.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <sstream>
#include <thread>

#include "agent/source/linux/source.h"
#include "causality/engine.h"

namespace etrace::agent::linux_source {
namespace {
using namespace std::chrono_literals;
namespace v1 = causality::v1;

class Capture final : public causality::IEventSink {
public:
	explicit Capture(int handoff = -1) : handoff_(handoff) {}
	std::vector<v1::Event> events;
	causality::Status emit(v1::Event e) override {
		if (events.size() >= 20000) {
			return causality::Status::BudgetExhausted("full");
		}
		events.push_back(std::move(e));
		const auto& last = events.back();
		if (handoff_ >= 0 && last.id().source_instance() == "pthread_lock" &&
		    last.wait().completion_relation() == v1::LOCK_RELEASE && eventfd_write(handoff_, 1))
			return causality::Status::Unavailable("mutex handoff acknowledgment failed");
		return causality::Status::Ok();
	}
	causality::Status flush(std::stop_token) override { return causality::Status::Ok(); }

private:
	const int handoff_;
};

struct Descriptor {
	int fd;
	~Descriptor() {
		if (fd >= 0)
			close(fd);
	}
	explicit Descriptor(int value) : fd(value) {}
	Descriptor(const Descriptor&) = delete;
	Descriptor& operator=(const Descriptor&) = delete;
};

int loopback_error(const char* op, int error, int status) {
	std::fprintf(stderr, "tcp_loopback: %s errno=%d\n", op, error);
	return status;
}

int exercise_loopback() {
	Descriptor server(socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, IPPROTO_TCP));
	if (server.fd < 0)
		return loopback_error("socket(server)", errno, 12);
	Descriptor client(socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, IPPROTO_TCP));
	if (client.fd < 0)
		return loopback_error("socket(client)", errno, 12);
	sockaddr_in address{.sin_family = AF_INET, .sin_addr = {htonl(INADDR_LOOPBACK)}};
	auto* addr = reinterpret_cast<sockaddr*>(&address);
	socklen_t size = sizeof(address);
	if (bind(server.fd, addr, size))
		return loopback_error("bind", errno, 12);
	if (getsockname(server.fd, addr, &size))
		return loopback_error("getsockname", errno, 12);
	if (listen(server.fd, 1))
		return loopback_error("listen", errno, 12);
	if (connect(client.fd, addr, size))
		return loopback_error("connect", errno, 12);
	timeval timeout{0, 15000};
	uint64_t cookie = 0;
	size = sizeof(cookie);
	if (getsockopt(client.fd, SOL_SOCKET, SO_COOKIE, &cookie, &size))
		return loopback_error("getsockopt(SO_COOKIE)", errno, 13);
	if (!cookie || size != sizeof(cookie))
		return loopback_error("invalid SO_COOKIE", 0, 13);
	if (setsockopt(client.fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)))
		return loopback_error("setsockopt(SO_RCVTIMEO)", errno, 13);
	char byte;
	const auto received = recv(client.fd, &byte, 1, 0);
	if (received != -1 || errno != EAGAIN)
		return loopback_error("recv(expected EAGAIN)", received < 0 ? errno : 0, 14);
	return 0;
}

TEST(LinuxKernel, LoopbackSupportsSocketCookieAndReceiveTimeout) {
	ASSERT_EQ(exercise_loopback(), 0);
}

int exercise_disk() {
	Descriptor disk(open("/dev/vda", O_RDONLY | O_CLOEXEC | O_DIRECT));
	if (disk.fd < 0) {
		std::fprintf(stderr, "block_io: open errno=%d\n", errno);
		return 15;
	}
	alignas(4096) char page[4096];
	const auto bytes = pread(disk.fd, page, sizeof(page), 0);
	if (bytes != sizeof(page)) {
		std::fprintf(stderr, "block_io: pread bytes=%zd errno=%d\n", bytes, bytes < 0 ? errno : 0);
		return 16;
	}
	return 0;
}

int exercise_services() {
	pthread_rwlock_t rw;
	pthread_spinlock_t spin;
	if (pthread_rwlock_init(&rw, nullptr) || pthread_rwlock_rdlock(&rw) || pthread_rwlock_unlock(&rw) ||
	    pthread_rwlock_wrlock(&rw) || pthread_rwlock_unlock(&rw) || pthread_rwlock_destroy(&rw))
		return 7;
	if (pthread_spin_init(&spin, PTHREAD_PROCESS_PRIVATE) || pthread_spin_lock(&spin) ||
	    pthread_spin_unlock(&spin) || pthread_spin_destroy(&spin))
		return 8;
	pthread_cond_t cond = PTHREAD_COND_INITIALIZER;
	pthread_mutex_t mu = PTHREAD_MUTEX_INITIALIZER;
	timespec expired{1, 0};
	if (pthread_mutex_lock(&mu) || pthread_cond_timedwait(&cond, &mu, &expired) != ETIMEDOUT ||
	    pthread_mutex_unlock(&mu) || pthread_cond_broadcast(&cond) || pthread_cond_destroy(&cond) ||
	    pthread_mutex_destroy(&mu))
		return 9;
	auto* page = mmap(nullptr, 65536, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
	if (page == MAP_FAILED)
		return 10;
	*static_cast<volatile char*>(page) = 1;
	if (munmap(page, 65536))
		return 11;
	if (const auto status = exercise_loopback())
		return status;
	return std::getenv("ETRACE_QEMU_KERNEL") ? exercise_disk() : 0;
}

bool waiting_on_mutex(const std::atomic<pid_t>& waiter, const pthread_mutex_t& mutex) {
	// A started thread may still be descheduled before it reaches the lock uprobe.
	const auto base = reinterpret_cast<std::uintptr_t>(&mutex);
	const auto deadline = std::chrono::steady_clock::now() + 5s;
	while (std::chrono::steady_clock::now() < deadline) {
		if (const auto tid = waiter.load(); tid > 0) {
			std::ifstream call("/proc/self/task/" + std::to_string(tid) + "/syscall");
			long number;
			std::uintptr_t address;
			unsigned operation;
			if (call >> number >> std::hex >> address >> operation && number == SYS_futex &&
			    address >= base && address - base < sizeof(mutex) &&
			    ((operation & FUTEX_CMD_MASK) == FUTEX_WAIT ||
			     (operation & FUTEX_CMD_MASK) == FUTEX_WAIT_BITSET))
				return true;
		}
		std::this_thread::sleep_for(2ms);
	}
	return false;
}

int exercise_mutex(int handoff) {
	pthread_mutex_t mutex;
	if (pthread_mutex_init(&mutex, nullptr) || pthread_mutex_lock(&mutex))
		return 1;
	int result = 0;
	std::atomic<pid_t> tid{0};
	std::jthread waiter([&] {
		tid.store(gettid());
		if (pthread_mutex_lock(&mutex)) {
			result = 2;
			return;
		}
		// The decoder binds the waiter's identity through /proc while the thread is still alive.
		pollfd receipt{handoff, POLLIN, 0};
		if (handoff >= 0 && (poll(&receipt, 1, 5000) != 1 || !(receipt.revents & POLLIN)))
			result = 18;
		if (pthread_mutex_unlock(&mutex))
			result = 2;
	});
	const bool contended = waiting_on_mutex(tid, mutex);
	if (pthread_mutex_unlock(&mutex))
		return 3;
	waiter.join();
	if (pthread_mutex_destroy(&mutex))
		return 4;
	if (result)
		return result;
	if (!contended) {
		std::fprintf(stderr, "pthread_lock: waiter did not enter the mutex futex before deadline\n");
		return 17;
	}
	int value = 0;
	timespec timeout{0, 5000000};
	if (syscall(SYS_futex, &value, FUTEX_WAIT_PRIVATE, 0, &timeout, nullptr, 0) != -1 || errno != ETIMEDOUT)
		return 5;
	return exercise_services();
}

class Workload {
public:
	explicit Workload(int handoff = -1) {
		if (start_ < 0)
			return;
		pid_ = fork();
		if (pid_ == 0) {
			alarm(30);
			eventfd_t token;
			if (eventfd_read(start_, &token))
				_exit(6);
			_exit(exercise_mutex(token == wait_for_capture ? handoff : -1));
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
	int run(bool expect_handoff = false) {
		if (eventfd_write(start_, expect_handoff ? wait_for_capture : 1))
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
	static constexpr eventfd_t wait_for_capture = 2;
	int start_ = eventfd(0, EFD_CLOEXEC);
	pid_t pid_ = -1;
};

void verify_mutex_handoff(const Capture& sink, const std::string& owner, uint64_t generation) {
	v1::WindowInput window;
	window.set_tenant("kernel");
	window.set_job_id("job");
	window.set_revision(1);
	auto calibrate = [&](v1::ClockStamp* t) {
		t->set_normalized_ns(t->raw_ns());
		t->set_uncertainty_ns(0);
		t->set_calibration_epoch(1);
		window.set_end_ns(std::max(window.end_ns(), t->normalized_ns() + 1));
	};
	int release = -1;
	std::string initialized;
	for (const auto& event : sink.events) {
		if (event.id().source_instance() != "pthread_lock")
			continue;
		auto& copy = *window.add_events();
		copy = event;
		copy.mutable_id()->set_sequence(window.events_size());
		calibrate(copy.mutable_stamp());
		if (copy.has_wait())
			calibrate(copy.mutable_wait()->mutable_end());
		const bool holder = copy.actor().opaque_id() == owner && copy.actor().generation() == generation;
		if (initialized.empty() && holder && copy.lifecycle().action() == v1::ResourceLifecycle::CREATE)
			initialized = copy.lifecycle().resource().SerializeAsString();
		if (initialized.empty() || copy.resources().empty() ||
		    copy.resources(0).SerializeAsString() != initialized)
			continue;
		if (holder && copy.synchronization().action() == v1::Synchronization::RELEASE)
			release = window.events_size() - 1;
		if (copy.wait().completion_relation() == v1::LOCK_RELEASE) {
			ASSERT_NE(copy.actor().opaque_id(), owner);
			ASSERT_FALSE(window.has_target());
			*window.mutable_target() = copy.id();
		}
	}
	ASSERT_TRUE(window.has_target());
	ASSERT_GE(release, 0);
	const auto expected = window.events(release).id();
	auto confirms = [&](const v1::DependencyEdge& edge) {
		return edge.relation() == v1::LOCK_RELEASE && edge.grade() == v1::SEMANTIC &&
		       edge.prerequisite().SerializeAsString() == expected.SerializeAsString() &&
		       edge.dependent().SerializeAsString() == window.target().SerializeAsString();
	};
	const auto complete = causality::solve(window);
	EXPECT_TRUE(std::ranges::any_of(complete.edges(), confirms)) << complete.DebugString();
	window.mutable_events()->DeleteSubrange(release, 1);
	const auto incomplete = causality::solve(window);
	EXPECT_FALSE(std::ranges::any_of(incomplete.edges(), [](const auto& edge) {
		return edge.relation() == v1::LOCK_RELEASE && edge.grade() == v1::SEMANTIC;
	}));
}

TEST(LinuxKernel, SharesSchedulerAndKeepsRemainingFutexSubscriberRunning) {
	if (geteuid() != 0 || !std::filesystem::exists("/sys/kernel/btf/vmlinux"))
		GTEST_SKIP() << "requires kernel BTF, root and host PID namespace";
	Workload first, second;
	const auto pid_a = first.pid(), pid_b = second.pid();
	ASSERT_GT(pid_a, 0);
	ASSERT_GT(pid_b, 0);
	auto pool = std::make_shared<ProbePool>();
	Capture a, b, duplicate;
	Source one(pid_a, 0, pool), two(pid_b, 0, pool), repeated(pid_a, 0, pool);
	causality::SourceConfig cfg{.host_id = "node", .job_id = "job", .max_events_per_second = 20000};
	auto status = one.start(cfg, a);
	ASSERT_TRUE(status.ok()) << status.message;
	status = two.start(cfg, b);
	ASSERT_TRUE(status.ok()) << status.message;
	EXPECT_FALSE(repeated.start(cfg, duplicate).ok());
	ASSERT_EQ(pool->subscribers(), 2U);
	EXPECT_FALSE(one.reconfigure({.policy_epoch = 1, .enabled_sources = {"pthread_lock"}}).ok());
	one.grant_deadline(std::chrono::steady_clock::now() - 1s);
	EXPECT_FALSE(one.reconfigure({.policy_epoch = 1, .enabled_sources = {"futex_sync"}}).ok());
	one.grant_deadline(std::chrono::steady_clock::now() + 10s);
	for (auto* source : {&one, &two}) {
		status = source->reconfigure({.policy_epoch = 1, .enabled_sources = {"futex_sync"}});
		ASSERT_TRUE(status.ok()) << status.message;
	}
	ASSERT_EQ(first.run(), 0);
	std::this_thread::sleep_for(150ms);
	one.stop();
	EXPECT_EQ(pool->subscribers(), 1U);
	ASSERT_EQ(second.run(), 0);
	std::this_thread::sleep_for(150ms);
	two.stop();
	EXPECT_EQ(pool->subscribers(), 0U);
	auto check = [](const Capture& capture, pid_t pid) {
		const auto prefix = std::to_string(pid) + ":";
		bool scheduled = false, futex = false;
		for (const auto& event : capture.events) {
			if (event.has_actor()) {
				EXPECT_TRUE(event.actor().opaque_id().starts_with(prefix));
			}
			scheduled |= event.id().source_instance() == "sched_base" && event.has_actor();
			futex |=
			        event.id().source_instance() == "futex_sync" && event.wait().outcome() == v1::TIMED_OUT;
		}
		EXPECT_TRUE(scheduled);
		EXPECT_TRUE(futex);
	};
	check(a, pid_a);
	check(b, pid_b);
	EXPECT_TRUE(duplicate.events.empty());
}

TEST(LinuxKernel, CollectsRealDispatchFutexAndMutexWithScopedProbes) {
	if (geteuid() != 0 || !std::filesystem::exists("/sys/kernel/btf/vmlinux")) {
		GTEST_SKIP() << "requires kernel BTF, root and host PID namespace";
	}
	Descriptor handoff(eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK));
	ASSERT_GE(handoff.fd, 0);
	Workload workload(handoff.fd);
	const auto target = workload.pid();
	ASSERT_GT(target, 0);
	std::ifstream stat("/proc/" + std::to_string(target) + "/stat");
	std::string line;
	ASSERT_TRUE(std::getline(stat, line));
	Capture sink(handoff.fd);
	Source source(target);
	EXPECT_EQ(source.usage().map_bytes, 0u);
	auto status = source.start({.host_id = "test", .job_id = "job", .max_events_per_second = 20000}, sink);
	ASSERT_TRUE(status.ok()) << status.message;
	auto started = source.usage();
	EXPECT_GT(started.map_bytes, 4u * 1024 * 1024);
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
	for (const auto& cap : source.capabilities().sources) {
		const bool enabled =
		        cap.name() == "sched_base" || std::ranges::find(selected, cap.name()) != selected.end();
		EXPECT_EQ(cap.active(), enabled) << cap.name();
		EXPECT_EQ(cap.configurable(), enabled && cap.name() != "sched_base") << cap.name();
		EXPECT_EQ(cap.unavailable_reason().empty(), enabled) << cap.name();
		const auto* state = cap.active() ? "active" : cap.configurable() ? "inactive" : "unavailable";
		std::cout << "ETRACE_PROBE " << cap.name() << ' ' << state << ' ' << cap.version() << ' '
		          << (cap.unavailable_reason().empty() ? "-" : cap.unavailable_reason()) << '\n';
	}
	const bool mutex_enabled = std::ranges::find(selected, "pthread_lock") != selected.end();
	ASSERT_EQ(workload.run(mutex_enabled), 0);
	auto usage = source.usage();
	EXPECT_EQ(usage.map_bytes, started.map_bytes);
	EXPECT_GE(usage.ring_saturation, 0.0);
	EXPECT_LE(usage.ring_saturation, 1.0);
	EXPECT_GE(usage.bpf_runtime_ns, started.bpf_runtime_ns);
	std::this_thread::sleep_for(150ms);
	EXPECT_TRUE(source.reconfigure({.policy_epoch = 2, .enabled_sources = {}}).ok());
	for (const auto& cap : source.capabilities().sources) {
		if (cap.configurable()) {
			EXPECT_FALSE(cap.active());
		}
	}
	source.stop();
	EXPECT_EQ(source.usage().map_bytes, 0u);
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
	EXPECT_TRUE(std::ranges::any_of(sink.events, [](auto& e) {
		return e.id().source_instance() == "futex_sync" && e.wait().outcome() == v1::TIMED_OUT;
	}));
	if (mutex_enabled) {
		verify_mutex_handoff(sink, id, generation);
		EXPECT_TRUE(std::ranges::any_of(sink.events, [](auto& e) {
			return e.id().source_instance() == "pthread_lock" &&
			       e.wait().completion_relation() == v1::LOCK_RELEASE;
		}));
	}
	auto observed = [&](std::string_view group, std::string_view kind, std::string_view label = {}) {
		return std::ranges::any_of(sink.events, [&](const auto& e) {
			if (e.id().source_instance() != group)
				return false;
			return std::ranges::any_of(e.resources(), [&](const auto& r) {
				return r.kind() == kind && (label.empty() || r.opaque_id() == label);
			});
		});
	};
	EXPECT_TRUE(observed("sched_base", "sched_priority"));
	if (std::getenv("ETRACE_QEMU_KERNEL")) {
		EXPECT_TRUE(observed("block_io", "block_request"));
	}
	if (std::ranges::find(selected, "pthread_spin") != selected.end()) {
		EXPECT_TRUE(observed("pthread_spin", "lock_mode", "spin"));
		for (const auto& cap : capabilities.sources) {
			if (cap.name() == "pthread_spin" && cap.version() == "core/2;spin-acquire-only") {
				EXPECT_TRUE(cap.resolves().empty());
				for (const auto& e : sink.events) {
					if (e.id().source_instance() == "pthread_spin") {
						ASSERT_GT(e.resources_size(), 0);
						EXPECT_TRUE(e.resources(0).partial());
						EXPECT_EQ(e.synchronization().action(), v1::Synchronization::ACQUIRE);
					}
				}
			}
		}
	}
	if (std::ranges::find(selected, "pthread_rwlock") != selected.end()) {
		EXPECT_TRUE(observed("pthread_rwlock", "lock_mode", "write"));
		EXPECT_TRUE(observed("pthread_rwlock", "lock_mode", "read"));
	}
	if (std::ranges::find(selected, "pthread_cond") != selected.end()) {
		EXPECT_TRUE(observed("pthread_cond", "condvar_wait"));
		EXPECT_TRUE(observed("pthread_cond", "condvar_broadcast"));
	}
	if (std::ranges::find(selected, "vm_fault") != selected.end()) {
		EXPECT_TRUE(observed("vm_fault", "fault_result", "minor"));
	}
	if (std::ranges::find(selected, "tcp_socket") != selected.end()) {
		EXPECT_TRUE(observed("tcp_socket", "tcp_wait_data"));
		EXPECT_TRUE(observed("tcp_socket", "socket_cookie"));
	}
}

TEST(LinuxKernel, ProbeTtlReturnsToBaselineAndRefusesStalePolicy) {
	if (geteuid() != 0 || !std::filesystem::exists("/sys/kernel/btf/vmlinux")) {
		GTEST_SKIP() << "requires kernel BTF, root and host PID namespace";
	}
	Workload workload;
	ASSERT_GT(workload.pid(), 0);
	Capture sink;
	Source source(workload.pid());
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
	const auto caps = source.capabilities();
	const auto ready = [&](std::string_view name) {
		return std::ranges::any_of(caps.sources,
		                           [&](const auto& c) { return c.name() == name && c.configurable(); });
	};
	if (ready("pthread_rwlock") && ready("pthread_spin") && ready("pthread_cond")) {
		ASSERT_TRUE(source.reconfigure({.policy_epoch = 6, .enabled_sources = {"pthread_sync"}}).ok());
		for (const auto& cap : source.capabilities().sources) {
			if (cap.name() == "pthread_rwlock" || cap.name() == "pthread_spin" ||
			    cap.name() == "pthread_cond") {
				EXPECT_TRUE(cap.active()) << cap.name();
			}
		}
		ASSERT_TRUE(source.reconfigure({.policy_epoch = 7, .enabled_sources = {"pthread_spin"}}).ok());
		for (const auto& cap : source.capabilities().sources) {
			EXPECT_EQ(cap.active(), cap.name() == "sched_base" || cap.name() == "pthread_spin")
			        << cap.name();
		}
	}
	std::jthread observer([&] {
		for (int i = 0; i < 16; ++i) {
			EXPECT_FALSE(source.capabilities().sources.empty());
			EXPECT_LE(source.usage().ring_saturation, 1.0);
		}
	});
	std::jthread concurrent([&] { source.stop(); });
	source.stop();
	concurrent.join();
	EXPECT_FALSE(source.reconfigure({.policy_epoch = 8}).ok());
}

}  // namespace
}  // namespace etrace::agent::linux_source
