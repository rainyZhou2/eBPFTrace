#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <tuple>

#include "causality/v1/events.pb.h"

namespace etrace::causality {

using EventKey = std::pair<std::string_view, uint64_t>;
using ResourceKey = std::tuple<std::string_view, std::string_view, std::string_view, uint64_t>;

EventKey key(const v1::EventId& id);
ResourceKey key(const v1::Identity& id);
bool valid(const v1::EventId& id);
bool valid(const v1::Identity& id);
bool stable(const v1::Identity& id);
bool has_resource(const v1::Event& event, const v1::Identity& id);
bool valid(const v1::Event& event);
bool same_process(const v1::ExecutionScope& a, const v1::ExecutionScope& b);
std::string_view latency_kind(const v1::Event& event);
std::optional<uint64_t> latency_duration_ns(const v1::Event& event);
std::string activity_record(const v1::Event& event);
bool valid_device_evidence(const v1::Event& event);

struct TimeRange {
	int64_t earliest;
	int64_t latest;
};

std::optional<TimeRange> time_range(const v1::ClockStamp& stamp);
std::optional<uint64_t> elapsed(const v1::ClockStamp& begin, const v1::ClockStamp& end);
bool comparable(const v1::Event& lhs, const v1::ClockStamp& a, const v1::Event& rhs, const v1::ClockStamp& b);
const v1::ClockStamp& start(const v1::Event& event);
const v1::ClockStamp* end(const v1::Event& event);
const v1::ClockStamp& dependency_time(const v1::Event& event, bool prerequisite);
bool add_duration(uint64_t a, uint64_t b, uint64_t& sum);
uint64_t distance(int64_t lower, int64_t upper);

}  // namespace etrace::causality
