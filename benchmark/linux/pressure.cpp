#include <sched.h>
#include <sys/mman.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <fstream>
#include <iostream>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <thread>

#include "agent/source/linux/source.h"

namespace {
using namespace std::chrono_literals;
using namespace etrace;
namespace linux_source = agent::linux_source;
namespace v1 = causality::v1;
using Clock = std::chrono::steady_clock;
constexpr size_t operations = 600;

struct Trial {
	std::array<int64_t, operations> samples;
	uint64_t checksum;
	int64_t elapsed_ns;
	double cpu_ms;
};

int64_t nanos(Clock::duration duration) {
	return std::chrono::duration_cast<std::chrono::nanoseconds>(duration).count();
}

double process_ms() {
	timespec ts{};
	if (clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &ts))
		throw std::runtime_error("process cpu clock unavailable");
	return ts.tv_sec * 1000.0 + ts.tv_nsec / 1e6;
}

uint64_t throttles() {
	std::ifstream input("/sys/fs/cgroup/cpu.stat");
	std::string name;
	uint64_t value;
	while (input >> name >> value)
		if (name == "nr_throttled")
			return value;
	throw std::runtime_error("requires cgroup v2 cpu.stat in the container namespace");
}

uint64_t work(uint64_t seed) {
	for (int i = 0; i < 350000; ++i) {
		seed ^= seed << 13;
		seed ^= seed >> 7;
		seed ^= seed << 17;
	}
	return seed;
}

class Mutex {
public:
	Mutex() {
		if (pthread_mutex_init(&lock_, nullptr))
			throw std::runtime_error("mutex init");
	}
	~Mutex() { pthread_mutex_destroy(&lock_); }
	Mutex(const Mutex&) = delete;
	Mutex& operator=(const Mutex&) = delete;
	void lock() {
		if (pthread_mutex_lock(&lock_))
			std::terminate();
	}
	void unlock() {
		if (pthread_mutex_unlock(&lock_))
			std::terminate();
	}

private:
	pthread_mutex_t lock_{};
};

Trial measure() {
	cpu_set_t allowed;
	if (sched_getaffinity(0, sizeof(allowed), &allowed))
		throw std::runtime_error("read affinity");
	int cpu = 0;
	while (cpu < CPU_SETSIZE && !CPU_ISSET(cpu, &allowed))
		++cpu;
	if (cpu == CPU_SETSIZE)
		throw std::runtime_error("missing cpu");
	CPU_ZERO(&allowed);
	CPU_SET(cpu, &allowed);
	if (sched_setaffinity(0, sizeof(allowed), &allowed))
		throw std::runtime_error("pin child");

	const auto pagesize = sysconf(_SC_PAGESIZE);
	if (pagesize <= 0 || pagesize > 65536)
		throw std::runtime_error("unsupported page size");
	const size_t length = operations * pagesize;
	void* pages = mmap(nullptr, length, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
	if (pages == MAP_FAILED)
		throw std::runtime_error("map pages");
	auto release = [length](void* ptr) { munmap(ptr, length); };
	std::unique_ptr<void, decltype(release)> mapping(pages, release);
	auto close_file = [](std::FILE* fd) { std::fclose(fd); };
	std::unique_ptr<std::FILE, decltype(close_file)> file(std::tmpfile(), close_file);
	if (!file)
		throw std::runtime_error("temporary file");
	Mutex lock;
	Trial trial{};
	uint64_t other = 0;
	for (int i = 0; i < 32; ++i)
		trial.checksum ^= work(i + 1);
	const auto cpu_start = process_ms();
	const auto begin = Clock::now();
	std::jthread peer([&] {
		for (size_t i = 0; i < operations; ++i) {
			other ^= work(i + 10000);
			std::lock_guard guard(lock);
			if (i % 16 == 0)
				std::this_thread::sleep_for(500us);
		}
	});
	for (size_t i = 0; i < operations; ++i) {
		auto started = Clock::now();
		auto* page = static_cast<unsigned char*>(pages) + pagesize * i;
		*static_cast<volatile unsigned char*>(page) = i;
		trial.checksum ^= work(i + 1);
		if (i % 64 == 0 && (std::fwrite(page, pagesize, 1, file.get()) != 1 || std::fflush(file.get()) ||
		                    fdatasync(fileno(file.get()))))
			throw std::runtime_error("temporary write or sync");
		{
			std::lock_guard guard(lock);
			trial.checksum += *page;
		}
		std::this_thread::yield();
		trial.samples[i] = nanos(Clock::now() - started);
	}
	peer.join();
	trial.checksum ^= other;
	trial.elapsed_ns = nanos(Clock::now() - begin);
	trial.cpu_ms = process_ms() - cpu_start;
	return trial;
}

int worker(int fd) {
	alarm(45);
	try {
		char start;
		if (recv(fd, &start, 1, 0) != 1)
			return 1;
		auto result = measure();
		return send(fd, &result, sizeof(result), MSG_NOSIGNAL) == sizeof(result) ? 0 : 2;
	} catch (const std::exception& error) {
		std::cerr << error.what() << '\n';
		return 3;
	}
}

class Child {
public:
	Child() {
		int pair[2];
		if (socketpair(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC, 0, pair))
			throw std::runtime_error("socketpair");
		pid_ = fork();
		if (!pid_) {
			close(pair[0]);
			_exit(worker(pair[1]));
		}
		close(pair[1]);
		if (pid_ < 0) {
			close(pair[0]);
			throw std::runtime_error("fork");
		}
		fd_ = pair[0];
	}
	~Child() {
		close(fd_);
		if (pid_ > 0) {
			kill(pid_, SIGKILL);
			while (waitpid(pid_, nullptr, 0) < 0 && errno == EINTR) {
			}
		}
	}
	Child(const Child&) = delete;
	Child& operator=(const Child&) = delete;
	pid_t pid() const { return pid_; }
	Trial run() {
		Trial trial{};
		if (send(fd_, "s", 1, MSG_NOSIGNAL) != 1 || recv(fd_, &trial, sizeof(trial), 0) != sizeof(trial))
			throw std::runtime_error("workload failed");
		int status;
		pid_t result;
		do {
			result = waitpid(pid_, &status, 0);
		} while (result < 0 && errno == EINTR);
		if (result != pid_)
			throw std::runtime_error("waitpid");
		pid_ = -1;
		if (!WIFEXITED(status) || WEXITSTATUS(status) != 0)
			throw std::runtime_error("worker failed");
		return trial;
	}

private:
	int fd_;
	pid_t pid_;
};

struct Counters : causality::IEventSink {
	uint64_t events{}, gaps{}, runnable{}, competitor{}, cfs{}, matched{}, faults{}, handoffs{}, bios{}, requests{},
	        irqs{}, reclaim{};

	causality::Status emit(v1::Event e) override {
		++events;
		gaps += e.has_gap();
		bool queued = e.execution().kind() == v1::CPU_RUNNABLE;
		runnable += queued;
		handoffs += e.wait().completion_relation() == v1::LOCK_RELEASE;
		for (const auto& id : e.resources()) {
			const auto& kind = id.kind();
			competitor += kind == "cpu_competitor";
			cfs += !queued && kind == "cfs_rq_throttle";
			matched += queued && kind == "cfs_rq_throttle";
			faults += kind == "page_fault";
			bios += kind == "bio" && e.has_wait();
			requests += kind == "block_request";
			irqs += kind == "irq" || kind == "softirq";
			reclaim += kind == "direct_reclaim" || kind == "memcg_reclaim";
		}
		return causality::Status::Ok();
	}
	causality::Status flush(std::stop_token) override { return causality::Status::Ok(); }
};

int run(std::string_view mode) {
	Child child;
	Counters counters;
	linux_source::Source source(child.pid());
	if (mode != "control") {
		auto status = source.start({.host_id = "local", .job_id = "pressure", .max_events_per_second = 50000},
		                           counters);
		if (!status.ok())
			throw std::runtime_error(status.message);
		if (mode == "targeted") {
			causality::ProbePolicy policy{.policy_epoch = 1, .max_events_per_second = 50000};
			for (const auto& cap : source.capabilities().sources) {
				if (cap.configurable())
					policy.enabled_sources.push_back(cap.name());
				else if (!cap.active())
					std::cerr << cap.name() << " unavailable " << cap.unavailable_reason() << '\n';
			}
			status = source.reconfigure(policy);
			if (!status.ok())
				throw std::runtime_error(status.message);
		}
	}
	std::this_thread::sleep_for(150ms);
	const auto initial = throttles();
	const auto cpu_start = process_ms();
	auto trial = child.run();
	const auto cpu_ms = process_ms() - cpu_start;
	const auto throttle_delta = throttles() - initial;
	source.stop();
	rusage usage{};
	if (getrusage(RUSAGE_SELF, &usage))
		throw std::runtime_error("collector memory");
	std::ranges::sort(trial.samples);
	auto percentile = [&](size_t p) { return trial.samples[(operations * p + 99) / 100 - 1] / 1000.0; };
	std::cout << "{\"mode\":\"" << mode << "\",\"operations\":" << operations << ",\"checksum\":" << trial.checksum
	          << ",\"ops_s\":" << operations * 1e9 / trial.elapsed_ns << ",\"p50_us\":" << percentile(50)
	          << ",\"p95_us\":" << percentile(95) << ",\"p99_us\":" << percentile(99)
	          << ",\"target_cpu_ms\":" << trial.cpu_ms << ",\"collector_cpu_ms\":" << cpu_ms
	          << ",\"peak_rss_kib\":" << usage.ru_maxrss << ",\"throttles\":" << throttle_delta
	          << ",\"events\":" << counters.events << ",\"gaps\":" << counters.gaps
	          << ",\"runnable\":" << counters.runnable << ",\"competitor\":" << counters.competitor
	          << ",\"cfs\":" << counters.cfs << ",\"quota_matches\":" << counters.matched
	          << ",\"faults\":" << counters.faults << ",\"lock_handoffs\":" << counters.handoffs
	          << ",\"bio\":" << counters.bios << ",\"requests\":" << counters.requests
	          << ",\"irqs\":" << counters.irqs << ",\"reclaim\":" << counters.reclaim << "}\n";
	return counters.gaps ? 2 : 0;
}
}  // namespace

int main(int argc, char** argv) {
	try {
		std::string_view mode = argc == 2 ? argv[1] : "";
		if (mode != "control" && mode != "baseline" && mode != "targeted")
			throw std::runtime_error("expected control, baseline or targeted");
		return run(mode);
	} catch (const std::exception& error) {
		std::cerr << error.what() << '\n';
		return 1;
	}
}
