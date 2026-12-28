#pragma once

#include "testutil.h"

namespace etrace::testing {
class ProcessScopeFixture {
public:
	explicit ProcessScopeFixture(uint32_t pid = 20, uint32_t tid = 21, uint64_t ns = 500000000) {
		write_file(root / "sys/kernel/random/boot_id", "boot");
		const auto process = root / std::to_string(pid);
		write_file(process + "/ns/pid", "");
		const auto ticks = ns * ::sysconf(_SC_CLK_TCK) / 1000000000;
		auto task = [ticks](const auto& dir, uint32_t id) {
			std::string fields = std::to_string(id) + " (task) S";
			for (int i = 4; i < 22; ++i)
				fields += " 0";
			write_file(dir + "/stat", fields + " " + std::to_string(ticks));
			write_file(dir + "/status", "NSpid: " + std::to_string(id));
		};
		task(process, pid);
		for (uint32_t id : {pid, tid, tid + 1})
			task(process + "/task/" + std::to_string(id), id);
	}
	TempDir root;
};
}  // namespace etrace::testing
