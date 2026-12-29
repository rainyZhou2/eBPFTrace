// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <sys/types.h>
#include "storage_capture.h"

namespace etrace::storage {

// Single native thread, one dedicated device and capture. The journal outlives the probes.
class LinuxWriteback final {
public:
	LinuxWriteback(Journal&, std::span<const std::byte> trusted_bpf, dev_t device, DeviceRef registry,
	               uint64_t unix_minus_monotonic);
	~LinuxWriteback();
	LinuxWriteback(const LinuxWriteback&) = delete;
	LinuxWriteback& operator=(const LinuxWriteback&) = delete;

	// Returns the original pwrite result, including short writes and errno.
	ssize_t write(std::string_view operation, std::string_view writeback, int fd, const void* data, size_t count,
	              off_t offset, uint64_t logical_offset) noexcept;
	// Call once after all device completions and before recording flush/ACK observations.
	[[nodiscard]] bool drain() noexcept;

private:
	struct Impl;
	std::unique_ptr<Impl> impl_;
};
}  // namespace etrace::storage
