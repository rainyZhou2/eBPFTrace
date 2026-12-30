#include "agent/policy/session_budget.h"

#include <algorithm>
#include <cmath>
#include <utility>

#include "agent/fact_options.h"

namespace etrace::agent::policy {
namespace {
using Field = uint64_t SessionResources::*;
constexpr std::pair<Field, std::string_view> dimensions[]{
        {&SessionResources::events_per_second, "events_per_second"},
        {&SessionResources::export_bytes_per_second, "export_bytes_per_second"},
        {&SessionResources::rss_bytes, "rss_bytes"},
        {&SessionResources::map_bytes, "map_bytes"},
        {&SessionResources::cpu_millis, "cpu_millis"},
        {&SessionResources::bpf_cpu_millis, "bpf_cpu_millis"}};

uint64_t committed(uint64_t limit) {
	return limit ? limit : UINT64_MAX;
}

uint64_t millis(double ratio) {
	return ratio > 0 && ratio <= 1024 ? static_cast<uint64_t>(std::ceil(1000 * ratio)) : UINT64_MAX;
}
}  // namespace

void decode_fields(config::Fields& fields, SessionResources& limits) {
	for (const auto& [member, name] : dimensions)
		fields(name, limits.*member);
}

SessionResources reservation(const FactOptions& options) {
	return {committed(options.events_per_second), committed(options.max_export_bytes_per_second),
	        committed(options.max_rss_bytes),     committed(options.max_map_bytes),
	        millis(options.max_cpu_ratio),        millis(options.max_bpf_cpu_ratio)};
}

std::string_view SessionResources::exceeds(const SessionResources& capacity) const {
	for (const auto& [member, name] : dimensions)
		if (capacity.*member && (this->*member == UINT64_MAX || this->*member > capacity.*member))
			return name;
	return {};
}

SessionResources SessionResources::peak(const SessionResources& other) const {
	SessionResources result;
	for (const auto& [member, name] : dimensions)
		result.*member = std::max(this->*member, other.*member);
	return result;
}

SessionResources& SessionResources::operator+=(const SessionResources& other) {
	for (const auto& [member, name] : dimensions) {
		auto& total = this->*member;
		total += std::min(UINT64_MAX - total, other.*member);
	}
	return *this;
}
}  // namespace etrace::agent::policy
