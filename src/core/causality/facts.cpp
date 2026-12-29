#include "core/causality/facts.h"

#include <charconv>
#include <limits>
#include <set>

#include "core/causality/evidence.h"
#include "platform/hex.h"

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
	if (e.has_workload_phase()) {
		const auto& phase = e.workload_phase();
		if (valid_workload(e) &&
		    ((phase.has_boundary_ref() && key(phase.boundary_ref()) != key(e.id())) ||
		     (!phase.has_boundary_ref() && phase.phase() == "TPOT" && phase.output_tokens() >= 2)) &&
		    phase.result() == v1::SATISFIED &&
		    ((phase.workload_kind() == "training" && phase.phase() == "STEP") ||
		     (phase.workload_kind() != "training" && (phase.phase() == "TPOT" || phase.phase() == "TTFT"))))
			return phase.phase();
		return {};
	}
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
std::optional<uint64_t> latency_duration_ns(const v1::Event& event) {
	const auto* finish = end(event);
	if (!finish)
		return {};
	auto duration = elapsed(event.stamp(), *finish);
	const auto& w = event.workload_phase();
	if (duration && w.phase() == "TPOT" && w.output_tokens() >= 2)
		*duration /= w.output_tokens() - 1;
	return duration;
}
std::string activity_record(const v1::Event& event) {
	std::string record;
	auto field = [&](const std::string& value) { record += std::to_string(value.size()) + ":" + value; };
	field(event.id().source_instance());
	field(std::to_string(event.id().sequence()));
	field(event.activity().activity_kind());
	for (auto* s : {&event.stamp(), &event.activity().end()}) {
		field(s->domain());
		field(std::to_string(s->raw_ns()));
	}
	return record;
}

bool valid_device_evidence(const v1::Event& event) {
	if (event.provider() != "etrace-device-coverage" || !event.dependencies().empty())
		return false;
	if (event.has_coverage_manifest()) {
		const auto& m = event.coverage_manifest();
		if (m.scope().kind() == "cpu_scheduler" || m.scope().kind() == "storage_request") {
			if (event.contract_revision() != 1 || !stable(m.scope()) ||
			    m.scope().scope() != event.host_id() || m.scope().opaque_id() != m.source() ||
			    m.scope().generation() != m.epoch() || !bounded(m.source()) ||
			    m.source() == event.id().source_instance() || m.classes_size() != 1 ||
			    m.classes(0) != m.scope().kind() || m.first_seq() != 1 || !m.sharing().empty() ||
			    !m.contexts().empty() || !has_resource(event, m.scope()))
				return false;
			if (m.close_kind() == v1::CoverageManifest::OPEN)
				return event.id().sequence() == 1 && !m.has_last_seq() && !m.has_event_count() &&
				       !m.has_watermark() && m.digest().empty() && !m.has_agent_received() &&
				       !m.has_agent_persisted();
			return m.close_kind() == v1::CoverageManifest::NATURAL_COMPLETION &&
			       event.id().sequence() == 2 && m.has_last_seq() && m.has_event_count() &&
			       m.event_count() <= 50000 && is_lower_hex(m.digest(), 64) && valid_stamp(m.watermark());
		}
		return stable(m.scope()) && (m.scope().kind() == "gpu" || m.scope().kind() == "gpu_partition") &&
		       m.scope().scope() == event.host_id() && bounded(m.source()) &&
		       m.source() != event.id().source_instance() && m.epoch() && m.classes_size() <= 32 &&
		       m.digest().size() <= 64 && m.contexts_size() <= 256 &&
		       (m.sharing().empty() || m.sharing() == "mps" || m.sharing() == "shared") &&
		       (m.close_kind() == v1::CoverageManifest::OPEN ||
		        m.close_kind() == v1::CoverageManifest::NATURAL_COMPLETION);
	}
	const auto& s = event.device_stall();
	if (!event.has_device_stall() || !stable(s.device()) || !stable(s.physical_device()) ||
	    s.device().scope() != event.host_id() || s.physical_device().scope() != event.host_id() ||
	    !valid(s.upstream_phase()) || !valid(s.blocked_phase()) ||
	    key(s.upstream_phase()) == key(s.blocked_phase()) || s.physical_device().kind() != "gpu" ||
	    (s.device().kind() != "gpu_partition" && key(s.device()) != key(s.physical_device())) ||
	    s.coverage_refs_size() > 32 || s.blocker_refs_size() > 64 || s.evidence_version() > 1 ||
	    !v1::DeviceStall_IntervalKind_IsValid(s.interval_kind()))
		return false;
	return elapsed(event.stamp(), s.end()).value_or(0) > 0;
}

bool same_process(const v1::ExecutionScope& a, const v1::ExecutionScope& b) {
	return stable(a.process()) && stable(b.process()) && key(a.process()) == key(b.process()) &&
	       a.host_boot_id() == b.host_boot_id() && a.pid_namespace() == b.pid_namespace() &&
	       a.namespace_tgid() == b.namespace_tgid() && a.host_tgid() == b.host_tgid();
}

namespace {
bool consistent_scope(const v1::Event& event) {
	const auto& scope = event.execution_scope();
	if (scope.has_owner() &&
	    (scope.owner().scope() != event.host_id() ||
	     scope.owner().opaque_id() != std::to_string(scope.host_tgid()) + ":" + std::to_string(scope.host_tid())))
		return false;
	if (scope.has_device() && scope.device().kind() != "gpu" && scope.device().kind() != "gpu_partition")
		return false;
	if (scope.has_device() && scope.has_physical_device() && scope.device().kind() == "gpu" &&
	    key(scope.device()) != key(scope.physical_device()))
		return false;
	auto matches = [&](const v1::Identity& r) {
		if (!stable(r))
			return true;
		const v1::Identity* expected = nullptr;
		if (r.kind() == "gpu_partition")
			expected = &scope.device();
		else if (r.kind() == "gpu")
			expected = &scope.physical_device();
		else if (r.kind() == "cuda_context")
			expected = &scope.context();
		else if (r.kind() == "cuda_stream")
			expected = &scope.stream();
		return !expected || (r.scope() == event.host_id() && stable(*expected) && key(r) == key(*expected));
	};
	if (!matches(event.actor()))
		return false;
	for (const auto& r : event.resources())
		if (!matches(r))
			return false;
	if (scope.has_device() && stable(event.collective().device()) &&
	    key(scope.device()) != key(event.collective().device()))
		return false;
	if (scope.has_context() && scope.has_stream() &&
	    (event.provider() == "etrace-cupti" || event.provider() == "etrace-workload")) {
		const auto& token = scope.stream().opaque_id();
		const auto prefix = scope.context().opaque_id() + ":";
		if (!token.starts_with(prefix))
			return false;
		uint32_t stream = 0;
		const auto* end = token.data() + token.size();
		const auto [pos, err] = std::from_chars(token.data() + prefix.size(), end, stream);
		if (err != std::errc{} || pos != end || stream == UINT32_MAX)
			return false;
	}
	return true;
}
}  // namespace

bool valid(const v1::Event& event) {
	if (!event.observation().evidence_ref().empty() &&
	    (event.provider() != "etrace.offcpu" || !is_lower_hex(event.observation().evidence_ref(), 64) ||
	     (event.stamp().domain() != "unix" && event.stamp().domain() != "legacy_wall_projection") ||
	     event.stamp().raw_ns() > INT64_MAX))
		return false;
	if ((!event.workload_cohort().empty() && !is_lower_hex(event.workload_cohort(), 64)) ||
	    event.probe_version().size() > 128 || (!event.probe_version().empty() && event.probe_source().empty()) ||
	    (event.synchronization().has_lease_until_ns() &&
	     (event.synchronization().action() != v1::Synchronization::ACQUIRE || !event.stamp().has_normalized_ns() ||
	      event.synchronization().lease_until_ns() <= event.stamp().normalized_ns())) ||
	    event.workload_class().size() > 128 || event.probe_source().size() > 128 ||
	    (!event.probe_source().empty() && event.provider() != "etrace-linux") || event.schema_version() != 1 ||
	    event.contract_revision() > 1 || event.capture_ref().size() > 256 || !valid(event.id()) ||
	    !bounded(event.job_id()) || !bounded(event.host_id()) || !bounded(event.provider(), 128) ||
	    !valid_stamp(event.stamp()) || event.payload_case() == v1::Event::PAYLOAD_NOT_SET ||
	    event.resources_size() > 32 || event.dependencies_size() > 64 || event.ByteSizeLong() > 65536 ||
	    (!event.trace_id().empty() && event.trace_id().size() != 16) ||
	    (!event.span_id().empty() && event.span_id().size() != 8) || (event.has_actor() && !valid(event.actor()))) {
		return false;
	}
	if (event.has_execution_scope()) {
		const auto& s = event.execution_scope();
		if (!consistent_scope(event) || !bounded(s.host_boot_id(), 64) || !s.host_tgid() ||
		    !s.namespace_tgid() || !s.pid_namespace() || !stable(s.process()) ||
		    s.process().scope() != event.host_id() || s.process().kind() != "process" ||
		    s.process().opaque_id() != s.host_boot_id() + ":" + std::to_string(s.host_tgid()) ||
		    (s.has_owner() && (!s.host_tid() || !s.namespace_tid() || s.owner().kind() != "thread" ||
		                       !stable(s.owner()) || key(s.owner()) != key(event.actor()))) ||
		    (s.has_device() &&
		     (!stable(s.device()) || s.device().scope() != event.host_id() ||
		      (!has_resource(event, s.device()) && key(event.collective().device()) != key(s.device())))) ||
		    (s.has_physical_device() &&
		     (!has_resource(event, s.physical_device()) || s.physical_device().kind() != "gpu")) ||
		    (s.has_context() && (!has_resource(event, s.context()) || s.context().kind() != "cuda_context")) ||
		    (s.has_stream() && (!has_resource(event, s.stream()) || s.stream().kind() != "cuda_stream")))
			return false;
	}
	if (event.activity().has_coverage_heartbeat()) {
		const auto& pulse = event.activity().coverage_heartbeat();
		if (event.provider() != "etrace-cupti" || event.activity().activity_kind() != "coverage_heartbeat" ||
		    !bounded(pulse.source()) || !pulse.epoch() || pulse.source() == event.id().source_instance() ||
		    event.activity().has_end() || event.resources_size() != 1 || !stable(event.resources(0)) ||
		    (event.resources(0).kind() != "gpu" && event.resources(0).kind() != "gpu_partition") ||
		    (pulse.has_watermark() && !valid_stamp(pulse.watermark())))
			return false;
	}
	if (event.collective().bridge_id().size() > 128 || event.collective().transport_id().size() > 128 ||
	    event.collective().interaction_id().size() > 256)
		return false;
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
	if (event.wait().prerequisites_size() > 64 ||
	    (event.wait().has_replay_gate() && (event.wait().replay_gate().candidates_size() > 64 ||
	                                        (event.wait().mode() != v1::ANY && event.wait().mode() != v1::QUORUM))))
		return false;
	if (event.wait().has_replay_gate() || event.storage_io().has_replay_gate()) {
		const auto& g = event.has_wait() ? event.wait().replay_gate() : event.storage_io().replay_gate();
		if (g.has_timeout_exit_ns() && (!event.wait().has_timeout_ns() || g.timeout_exit_ns() > INT64_MAX))
			return false;
		if (g.winner_costs_size()) {
			if (g.winner_costs_size() != g.candidates_size() || !g.has_cancellation_barrier_ns() ||
			    g.no_cancellation())
				return false;
			std::set<EventKey> ids;
			for (const auto& cost : g.winner_costs())
				if (!valid(cost.winner()) || cost.cancellation_ns() > INT64_MAX ||
				    !ids.insert(key(cost.winner())).second)
					return false;
			for (const auto& candidate : g.candidates())
				if (!ids.erase(key(candidate)))
					return false;
		}
	}
	if (const auto& c = event.collective(); c.progress_services_size()) {
		if (c.has_progress_service() || c.progress_services_size() > 64 || c.progress_services_size() < 2)
			return false;
		std::set<EventKey> unique;
		for (const auto& ref : c.progress_services())
			if (!valid(ref) || key(ref) == key(event.id()) || !unique.insert(key(ref)).second)
				return false;
	}
	if (const auto& w = event.workload_phase(); w.expected_experts_size() || !w.schedule_id().empty()) {
		if (w.workload_kind() != "training" || w.schedule_id().size() > 256 ||
		    (w.expected_experts_size() &&
		     (w.phase() != "MOE_DISPATCH" || w.expected_experts_size() > 64 ||
		      std::set<uint32_t>(w.expected_experts().begin(), w.expected_experts().end()).size() !=
		              static_cast<size_t>(w.expected_experts_size()))))
			return false;
	}
	if (event.has_delay_controls()) {
		const auto& c = event.delay_controls();
		if ((!event.has_execution() && !event.has_activity()) || c.context_digest().size() != 64)
			return false;
		for (const auto* ref : {&c.before(), &c.local(), &c.peer(), &c.healthy_device()})
			if (ref->ByteSizeLong() && (!valid(*ref) || key(*ref) == key(event.id())))
				return false;
	}
	for (const auto& id : event.wait().prerequisites()) {
		if (!valid(id)) {
			return false;
		}
	}
	if ((event.has_topology_binding() && !valid_topology(event)) ||
	    (event.has_storage_io() && !valid_storage_io(event)) ||
	    (event.has_transfer_segment() && !valid_transfer(event)) ||
	    ((event.has_batch_membership() || event.has_workload_phase()) && !valid_workload(event)) ||
	    (event.has_collective() &&
	     (!v1::Phase_IsValid(event.collective().phase()) || event.collective().phase() == v1::PHASE_UNSPECIFIED ||
	      !v1::Outcome_IsValid(event.collective().outcome()))) ||
	    (event.has_coverage_manifest() && !valid_device_evidence(event)) ||
	    (event.has_group_membership() && !valid_membership_chunk(event.group_membership())) ||
	    event.wait().prerequisites_size() > 64 || event.collective().members_size() > 4096 ||
	    event.capabilities().sources_size() > 32 ||
	    (event.has_lifecycle() && !valid(event.lifecycle().resource()))) {
		return false;
	}
	if (event.has_capabilities()) {
		if (event.capabilities().has_profile() && (event.capabilities().profile().ByteSizeLong() > 32768 ||
		                                           event.capabilities().profile().sources_size() > 32 ||
		                                           event.capabilities().profile().job_id() != event.job_id()))
			return false;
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
	if (event.has_batch_membership() && event.batch_membership().has_end())
		return &event.batch_membership().end();
	if (event.has_workload_phase() && event.workload_phase().has_end())
		return &event.workload_phase().end();
	if (event.has_storage_io() && event.storage_io().has_end())
		return &event.storage_io().end();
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
