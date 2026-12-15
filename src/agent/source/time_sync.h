#pragma once
#include <cstdint>
#include <string>
#include <string_view>
namespace etrace::agent {
struct TimeSync {
	std::string source;
	bool synced = false;
	int64_t offset_ns = 0;
	uint64_t error_ns = 0;
};
TimeSync parse_sync(std::string_view payload, int64_t now_ns);
TimeSync read_sync(const std::string& mode, const std::string& path, int64_t now_ns);
}  // namespace etrace::agent
