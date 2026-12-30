#include "toolkit/inventory_document.h"

#include <fcntl.h>
#include <charconv>
#include <set>

#include "platform/digest.h"
#include "platform/hex.h"
#include "recorder/io.h"
#include "toolkit/replay_service.h"

namespace etrace::toolkit::inventory {
using Json = nlohmann::json;
std::string field(const Json& j, const char* name, bool required) {
	if (!required && !j.contains(name))
		return {};
	auto s = j.at(name).get<std::string>();
	if (s.empty() || s.size() > 256 || s.find('\0') != s.npos)
		throw InvalidInput("invalid inventory field");
	return s;
}
uint64_t decimal(const std::string& s) {
	uint64_t n = 0;
	auto [end, error] = std::from_chars(s.data(), s.data() + s.size(), n);
	if (!n || error != std::errc{} || end != s.data() + s.size() || s.front() == '0')
		throw InvalidInput("invalid positive decimal");
	return n;
}
uint32_t rank_number(const Json& j) {
	if (!j.is_number_unsigned() || j.get<uint64_t>() > UINT32_MAX)
		throw InvalidInput("invalid rank");
	return j.get<uint32_t>();
}
Document read(const std::filesystem::path& path, std::string_view expected_digest) {
	auto file = recorder::io::open(path, O_RDONLY);
	auto size = file.size();
	if (size > 8 * 1024 * 1024)
		throw Limit("inventory exceeds 8 MiB");
	auto raw = file.read(0, size);
	auto digest = sha256_hex(raw);
	if (!expected_digest.empty() && digest != expected_digest)
		throw InvalidInput("inventory document digest mismatch");
	std::vector<std::set<std::string>> objects;
	auto j = Json::parse(raw, [&](int depth, Json::parse_event_t event, Json& value) {
		if (depth > 8)
			throw InvalidInput("inventory nesting exceeds limit");
		if (event == Json::parse_event_t::object_start)
			objects.emplace_back();
		if (event == Json::parse_event_t::key && !objects.back().insert(value.get<std::string>()).second)
			throw InvalidInput("duplicate inventory field");
		if (event == Json::parse_event_t::object_end)
			objects.pop_back();
		return true;
	});
	return {std::move(j), std::move(digest)};
}
}  // namespace etrace::toolkit::inventory
