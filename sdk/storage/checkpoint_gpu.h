// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cstdint>
#include <string_view>

namespace etrace::storage {
class Journal;

class CheckpointGpu final {
public:
	struct Result {
		int status;
		bool recorded;
	};
	using Launch = int(void*) noexcept;

	// One synchronous invocation on this thread. Zero denotes successful kernel submission.
	// All arguments are borrowed for this call. No CUDA synchronization is performed.
	[[nodiscard]] static Result submit(Journal&, std::string_view future, uint64_t generation,
	                                   const char* loaded_cupti_path, Launch& launch, void* context) noexcept;
};
}  // namespace etrace::storage
