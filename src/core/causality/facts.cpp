#include "core/causality/facts.h"

#include <limits>

namespace etrace::causality {
namespace {

bool bounded(std::string_view field, size_t limit = 256) {
	return !field.empty() && field.size() <= limit;
}

bool valid_stamp(const v1::ClockStamp& stamp) {
	return bounded(stamp.domain()) && stamp.calibration_epoch() > 0 &&
	       (!stamp.has_uncertainty_ns() || stamp.has_normalized_ns());
}

}  // namespace

EventKey key(const v1::EventId& id) {
	return {id.source_instance(), id.sequence()};
}

ResourceKey key(const v1::Identity& id) {
	return {id.kind(), id.scope(), id.opaque_id(), id.generation()};
}

bool valid(const v1::EventId& id) {
	return bounded(id.source_instance()) && id.sequence() > 0;
}

bool valid(const v1::Identity& id) {
	return bounded(id.kind(), 64) && bounded(id.scope()) && bounded(id.opaque_id()) &&
	       (id.partial() || id.generation() > 0);
}

bool stable(const v1::Identity& id) {
	return valid(id) && !id.partial();
}

bool has_resource(const v1::Event& event, const v1::Identity& id) {
	if (!stable(id)) {
		return false;
	}
	if (event.has_actor() && stable(event.actor()) && key(event.actor()) == key(id)) {
		return true;
	}
	for (const auto& resource : event.resources()) {
		if (stable(resource) && key(resource) == key(id)) {
			return true;
		}
	}
	return false;
}

std::string_view latency_kind(const v1::Event& e) {
	if (e.provider() != "etrace-pytorch" || !e.has_observation() || !e.dependencies().empty() ||
	    !e.resources().empty() || e.has_actor())
		return {};
	switch (e.observation().kind()) {
		case v1::ObservedInterval::STEP:
			return "STEP";
		case v1::ObservedInterval::TTFT:
			return "TTFT";
		case v1::ObservedInterval::TPOT:
			return "TPOT";
		default:
			return {};
	}
}
bool valid_device_evidence(const v1::Event& event) {
	const auto& s = event.device_stall();
	if (event.provider() != "etrace-device-coverage" || !s.activity_coverage_complete() || !stable(s.device()) ||
	    !stable(s.physical_device()) || s.device().scope() != event.host_id() ||
	    s.physical_device().scope() != event.host_id() || !valid(s.upstream_phase()) || !valid(s.blocked_phase()) ||
	    key(s.upstream_phase()) == key(s.blocked_phase()) || s.physical_device().kind() != "gpu" ||
	    (s.device().kind() != "gpu_partition" && key(s.device()) != key(s.physical_device())) ||
	    !event.dependencies().empty())
		return false;
	return elapsed(event.stamp(), s.end()).value_or(0) > 0;
}

bool valid(const v1::Event& event) {
	if (event.schema_version() != 1 || !valid(event.id()) || !bounded(event.job_id()) ||
	    !bounded(event.host_id()) || !bounded(event.provider(), 128) || !valid_stamp(event.stamp()) ||
	    event.payload_case() == v1::Event::PAYLOAD_NOT_SET || event.resources_size() > 32 ||
	    event.dependencies_size() > 64 || event.ByteSizeLong() > 65536 ||
	    (!event.trace_id().empty() && event.trace_id().size() != 16) ||
	    (!event.span_id().empty() && event.span_id().size() != 8) || (event.has_actor() && !valid(event.actor()))) {
		return false;
	}
	for (const auto& resource : event.resources()) {
		if (!valid(resource)) {
			return false;
		}
	}
	for (const auto& dependency : event.dependencies()) {
		if (!valid(dependency.prerequisite()) || !v1::Relation_IsValid(dependency.relation()) ||
		    dependency.relation() == v1::RELATION_UNSPECIFIED ||
		    (dependency.has_resource() && !valid(dependency.resource()))) {
			return false;
		}
	}
	for (const auto& id : event.wait().prerequisites()) {
		if (!valid(id)) {
			return false;
		}
	}
	if (event.wait().prerequisites_size() > 64 || event.collective().members_size() > 4096 ||
	    event.capabilities().sources_size() > 32 ||
	    (event.has_lifecycle() && !valid(event.lifecycle().resource()))) {
		return false;
	}
	if (event.has_capabilities()) {
		for (const auto& source : event.capabilities().sources()) {
			if (!bounded(source.name(), 64) || source.version().size() > 128 ||
			    source.unavailable_reason().size() > 256 || source.prerequisites_size() > 32 ||
			    source.resolves_size() > 32 || source.exclusivity_group().size() > 64) {
				return false;
			}
		}
	}
	auto* finish = end(event);
	return !finish || valid_stamp(*finish);
}

std::optional<TimeRange> time_range(const v1::ClockStamp& stamp) {
	if (!stamp.has_normalized_ns() || !stamp.has_uncertainty_ns() ||
	    stamp.uncertainty_ns() > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
		return {};
	}
	auto t = stamp.normalized_ns();
	auto u = static_cast<int64_t>(stamp.uncertainty_ns());
	if (t < std::numeric_limits<int64_t>::min() + u || t > std::numeric_limits<int64_t>::max() - u) {
		return {};
	}
	return TimeRange{t - u, t + u};
}

std::optional<uint64_t> elapsed(const v1::ClockStamp& begin, const v1::ClockStamp& end) {
	if (begin.domain() != end.domain() || begin.calibration_epoch() != end.calibration_epoch() ||
	    end.raw_ns() < begin.raw_ns()) {
		return {};
	}
	return end.raw_ns() - begin.raw_ns();
}

bool comparable(const v1::Event& lhs, const v1::ClockStamp& a, const v1::Event& rhs, const v1::ClockStamp& b) {
	return lhs.host_id() == rhs.host_id() && a.domain() == b.domain() &&
	       a.calibration_epoch() == b.calibration_epoch();
}

const v1::ClockStamp& start(const v1::Event& event) {
	return event.stamp();
}

const v1::ClockStamp* end(const v1::Event& event) {
	if (event.has_execution() && event.execution().has_end()) {
		return &event.execution().end();
	}
	if (event.has_activity() && event.activity().has_end()) {
		return &event.activity().end();
	}
	if (event.has_device_stall() && event.device_stall().has_end()) {
		return &event.device_stall().end();
	}
	if (event.has_observation() && event.observation().has_end()) {
		return &event.observation().end();
	}
	if (event.has_wait() && event.wait().has_end()) {
		return &event.wait().end();
	}
	return nullptr;
}

const v1::ClockStamp& dependency_time(const v1::Event& event, bool prerequisite) {
	const auto* finish = end(event);
	return finish && (prerequisite || event.has_wait()) ? *finish : start(event);
}

bool add_duration(uint64_t a, uint64_t b, uint64_t& sum) {
	if (b > std::numeric_limits<uint64_t>::max() - a) {
		return false;
	}
	sum = a + b;
	return true;
}

uint64_t distance(int64_t lower, int64_t upper) {
	return static_cast<uint64_t>(upper) - static_cast<uint64_t>(lower);
}

}  // namespace etrace::causality
