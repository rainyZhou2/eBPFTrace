#pragma once

#include <cstdint>
#include <string_view>

namespace etrace::causality::v1 {
class Diagnosis;
class Event;
}  // namespace etrace::causality::v1

namespace etrace::query {

struct EvidenceHealth {
	std::string_view state;
	std::string_view summary;
	std::string_view action;
};

EvidenceHealth diagnosis_health(const causality::v1::Diagnosis& report);
EvidenceHealth heartbeat_health(const causality::v1::Event& observation, int64_t now_ns);
EvidenceHealth missing_heartbeat();
}  // namespace etrace::query
