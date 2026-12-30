#pragma once

#include <cstdint>
#include <string_view>

namespace etrace::config {
class Fields;
}

namespace etrace::agent {
struct FactOptions;
}

namespace etrace::agent::policy {

struct SessionResources {
	uint64_t events_per_second = 0;
	uint64_t export_bytes_per_second = 0;
	uint64_t rss_bytes = 0;
	uint64_t map_bytes = 0;
	uint64_t cpu_millis = 0;
	uint64_t bpf_cpu_millis = 0;

	[[nodiscard]] std::string_view exceeds(const SessionResources& capacity) const;
	SessionResources peak(const SessionResources& other) const;
	SessionResources& operator+=(const SessionResources& other);
};

SessionResources reservation(const FactOptions& options);
void decode_fields(config::Fields& fields, SessionResources& limits);

}  // namespace etrace::agent::policy
