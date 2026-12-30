#include <algorithm>
#include "symbol/debuginfod.h"

namespace etrace::symbol {
bool valid_build_id(const std::string& id) {
	if (id.size() < 2 || id.size() > 128) {
		return false;
	}
	return std::all_of(id.begin(), id.end(),
	                   [](char c) { return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'); });
}

void decode_fields(config::Fields& f, DebuginfodConfig& c) {
	f("urls", c.urls)("cache_dir", c.cache_dir)("cache_max_bytes", c.cache_max_bytes)(
	        "max_file_bytes", c.max_file_bytes)("timeout", c.timeout)("workers", c.workers)(
	        "queue_size", c.queue_size)("retry_after", c.retry_after);
}

}  // namespace etrace::symbol
