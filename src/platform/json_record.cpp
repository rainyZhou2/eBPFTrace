#include "platform/json_record.h"
#include <nlohmann/json.hpp>

namespace etrace {
nlohmann::json parse_flat_record(std::string_view text) {
	using Json = nlohmann::json;
	using Event = Json::parse_event_t;
	struct NestedRecord {};
	size_t keys = 0;
	auto inspect = [&](int depth, Event event, Json&) {
		if ((event == Event::object_start && depth != 0) || (event == Event::array_start && depth != 1))
			throw NestedRecord{};
		if (event == Event::key)
			++keys;
		return true;
	};
	try {
		auto record = Json::parse(text, inspect, false);
		if (record.is_object() && record.size() == keys)
			return record;
	} catch (const NestedRecord&) {
		return {};
	}
	return {};
}
}  // namespace etrace
