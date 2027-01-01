// SPDX-License-Identifier: Apache-2.0
#include "checkpoint_gpu.h"

#include <dlfcn.h>
#include <sys/random.h>
#include <sys/stat.h>
#include <unistd.h>

#include <chrono>
#include <cstring>
#include <fstream>
#include <memory>
#include <sstream>
#include <string>

#include "../cupti/etrace_activity.h"
#include "storage_capture.h"

namespace etrace::storage {
namespace {
struct Release {
	void operator()(void* library) const noexcept { dlclose(library); }
};

struct Bridge {
	std::unique_ptr<void, Release> library;
	decltype(&etrace_activity_submission_begin) begin = nullptr;
	decltype(&etrace_activity_submission_end) end = nullptr;
	decltype(&etrace_activity_push) push = nullptr;
	decltype(&etrace_activity_pop) pop = nullptr;
	decltype(&etrace_activity_current_device_uuid) device = nullptr;

	bool open(const char* path) noexcept {
		if (!path || path[0] != '/' || strnlen(path, 4096) >= 4096)
			return false;
		library.reset(dlopen(path, RTLD_LAZY | RTLD_LOCAL | RTLD_NOLOAD));
		if (!library)
			return false;
		begin = reinterpret_cast<decltype(begin)>(dlsym(library.get(), "etrace_activity_submission_begin"));
		end = reinterpret_cast<decltype(end)>(dlsym(library.get(), "etrace_activity_submission_end"));
		push = reinterpret_cast<decltype(push)>(dlsym(library.get(), "etrace_activity_push"));
		pop = reinterpret_cast<decltype(pop)>(dlsym(library.get(), "etrace_activity_pop"));
		device =
		        reinterpret_cast<decltype(device)>(dlsym(library.get(), "etrace_activity_current_device_uuid"));
		return begin && end && push && pop && device;
	}
};

bool hex_id(const char (&text)[33]) noexcept {
	const std::string_view value(text, 32);
	return !text[32] && value.find_first_not_of("0123456789abcdef") == std::string_view::npos &&
	       value.find_first_not_of('0') != std::string_view::npos;
}

struct Process {
	std::string boot;
	uint64_t birth_ns = 0;
	uint64_t pid_namespace = 0;
	pid_t pid = getpid();

	bool read() noexcept {
		try {
			struct stat info{};
			if (!(std::ifstream("/proc/sys/kernel/random/boot_id") >> boot) ||
			    stat("/proc/self/ns/pid", &info) || !info.st_ino)
				return false;
			pid_namespace = info.st_ino;
			std::string line;
			std::ifstream input("/proc/self/stat");
			if (!std::getline(input, line) || line.rfind(')') == std::string::npos)
				return false;
			std::istringstream fields(line.substr(line.rfind(')') + 1));
			for (int i = 3; i < 22; ++i)
				if (!(fields >> line))
					return false;
			const auto hz = sysconf(_SC_CLK_TCK);
			uint64_t ticks = 0;
			constexpr uint64_t ns = 1000000000;
			if (hz <= 0 || !(fields >> ticks) || ticks / hz >= UINT64_MAX / ns ||
			    ticks % hz > UINT64_MAX / ns)
				return false;
			birth_ns = ticks / hz * ns + ticks % hz * ns / hz;
			return birth_ns > 0;
		} catch (...) {
			return false;
		}
	}
};
}  // namespace

CheckpointGpu::Result CheckpointGpu::submit(Journal& journal, std::string_view future, uint64_t generation,
                                            const char* path, Launch& launch, void* context) noexcept {
	Bridge bridge;
	Process proc;
	uint64_t external = 0;
	char uuid[33]{};
	const auto now = std::chrono::duration_cast<std::chrono::nanoseconds>(
	                         std::chrono::system_clock::now().time_since_epoch())
	                         .count();
	if (now <= 0 || !proc.read() || !journal.claim_join(future, generation, proc.boot, now) || !bridge.open(path) ||
	    bridge.device(uuid) || !hex_id(uuid) ||
	    getrandom(&external, sizeof(external), GRND_NONBLOCK) != sizeof(external) || !external)
		return {launch(context), false};

	const auto token = bridge.begin();
	if (!token)
		return {launch(context), false};
	const bool pushed = bridge.push(external) == 0;
	const int status = launch(context);
	const bool paired = pushed && bridge.pop(external) == 0;
	etrace_submission_scope scope{};
	const int observed = bridge.end(token, &scope);
	if (status || !paired || observed || !scope.context || scope.stream == UINT32_MAX || !scope.generation ||
	    !hex_id(scope.session) || std::memcmp(uuid, scope.device_uuid, sizeof(uuid)))
		return {status, false};
	try {
		const auto row = std::to_string(generation) + "\t" + std::to_string(external) + "\t" + uuid + "\t" +
		                 std::to_string(proc.birth_ns) + "\t" + std::to_string(proc.pid) + "\t" +
		                 std::to_string(proc.pid_namespace) + "\t" + scope.session + "\t" +
		                 std::to_string(scope.context) + "\t" + std::to_string(scope.stream) + "\t" +
		                 std::to_string(scope.generation);
		return {status, journal.checkpoint_kernel(row)};
	} catch (...) {
		return {status, journal.reject()};
	}
}
}  // namespace etrace::storage
