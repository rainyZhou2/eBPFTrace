#pragma once
#include <filesystem>
#include <nlohmann/json.hpp>
namespace etrace::toolkit::inventory {
struct Document {
	nlohmann::json body;
	std::string digest;
};
Document read(const std::filesystem::path& path, std::string_view expected_digest = {});
std::string field(const nlohmann::json&, const char* name, bool required = true);
uint64_t decimal(const std::string&);
uint32_t rank_number(const nlohmann::json&);
}  // namespace etrace::toolkit::inventory
