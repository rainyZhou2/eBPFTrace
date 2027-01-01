// SPDX-License-Identifier: Apache-2.0
#include "checkpoint_gpu.h"
#include "storage_capture.h"

#include <dlfcn.h>
#include <cassert>
#include <cstdlib>
#include <fstream>
#include <iostream>

using namespace etrace::storage;

namespace {
struct Submission {
	uint64_t (*current)();
	unsigned count = 0;
	int status = 0;
	uint64_t observed = 0;
};

int submit(void* opaque) noexcept {
	auto& state = *static_cast<Submission*>(opaque);
	++state.count;
	state.observed = state.current ? state.current() : 0;
	return state.status;
}
}  // namespace

int main(int argc, char* argv[]) {
	assert(argc == 4 && !setenv("TEST_GPU_SCOPE", argv[3], 1));
	const std::string_view mode(argv[3]);
	void* library = nullptr;
	Submission call{};
	if (mode != "unloaded") {
		library = dlopen(argv[2], RTLD_NOW | RTLD_LOCAL);
		assert(library);
		call.current = reinterpret_cast<decltype(call.current)>(dlsym(library, "pending_token"));
		assert(call.current);
	}
	Scope scope{"job", "cluster", "capture", "snap", "trainer", "", Role::Trainer};
	assert(std::ifstream("/proc/sys/kernel/random/boot_id") >> scope.boot);
	if (mode == "boot")
		scope.boot = "foreign";
	Journal trainer(argv[1], "gpu", scope);
	assert(trainer.checkpoint({"ckpt", 3, "s", "f", 1, 0, 0}));
	if (mode != "pending")
		assert(trainer.join("f", 3, 60, 86, mode == "failed_join" ? Outcome::Error : Outcome::Satisfied));
	call.status = mode == "launch_failed" ? 13 : 0;
	auto reply = CheckpointGpu::submit(trainer, "f", mode == "stale" ? 2 : 3, argv[2], submit, &call);
	assert(reply.status == call.status && reply.recorded == (mode == "ok") && call.count == 1);
	if (call.current)
		assert(!call.current());
	if (mode == "ok") {
		assert(call.observed);
		std::cout << call.observed;
		auto duplicate = CheckpointGpu::submit(trainer, "f", 3, argv[2], submit, &call);
		assert(!duplicate.recorded && !call.observed && call.count == 2);
	}
	assert(trainer.seal());
	if (library)
		assert(!dlclose(library));
}
