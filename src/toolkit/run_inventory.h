#pragma once

#include <cstdint>
#include <filesystem>
#include <map>
#include <set>
#include <string>
#include <string_view>

namespace etrace::toolkit {
inline constexpr char kUnverifiedDeviceProcess[] = "device_process_binding_unverified";

struct Member {
	uint32_t rank;
	std::string host_id, file, device;
	uint64_t generation;
	std::string boot_id, process_generation, archive_digest, authorization_ref;
};
struct RunInventory {
	std::string tenant, job_id, run_id, group_uuid, membership_epoch, digest;
	std::set<uint32_t> expected;
	std::map<uint32_t, Member> inputs;
	const Member& at(uint32_t rank) const;
};
RunInventory read_inventory(const std::filesystem::path& path);
bool same_gpu(std::string_view lhs, std::string_view rhs);
}  // namespace etrace::toolkit
