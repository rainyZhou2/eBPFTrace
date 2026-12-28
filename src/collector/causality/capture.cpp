#include "collector/causality/capture.h"
#include <algorithm>
#include <map>
#include <vector>
#include "analysis/probe_plan.h"
#include "core/causality/facts.h"
#include "platform/digest.h"
#include "platform/hex.h"

namespace etrace::collector {
namespace v1 = causality::v1;
namespace {
bool verify_quantile(causality::Repository& repo, std::string_view tenant, const v1::CaptureTrigger& trigger,
                     const v1::Event& scope, int64_t now) {
	causality::Job query;
	query.input_cutoff = now;
	query.request.set_job_id(scope.job_id());
	query.request.set_begin_ns(trigger.sample_window_begin_ns());
	query.request.set_end_ns(trigger.sample_window_end_ns());
	auto input = repo.load(tenant, query, 50000, 32u << 20);
	if (input.truncated())
		return false;
	std::map<causality::EventKey, uint64_t> samples;
	for (const auto& id : trigger.samples())
		if (!causality::valid(id) || !samples.emplace(causality::key(id), 0).second)
			return false;
	for (const auto& event : input.events()) {
		auto it = samples.find(causality::key(event.id()));
		if (it == samples.end())
			continue;
		const auto* finish = causality::end(event);
		if (it->second || !finish || causality::comparison_key(event) != trigger.comparison() ||
		    !event.stamp().has_normalized_ns() || event.host_id() != scope.host_id() ||
		    event.job_id() != scope.job_id() ||
		    (event.provider() != "etrace-linux" && event.provider() != "etrace.offcpu") ||
		    (!event.has_wait() && !event.has_observation() && event.execution().kind() != v1::CPU_RUNNABLE) ||
		    event.stamp().normalized_ns() < trigger.sample_window_begin_ns() || !finish->has_normalized_ns() ||
		    finish->normalized_ns() > trigger.sample_window_end_ns())
			return false;
		it->second = causality::latency_duration_ns(event).value_or(0);
	}
	std::vector<uint64_t> values;
	for (const auto& entry : samples) {
		if (!entry.second)
			return false;
		values.push_back(entry.second);
	}
	if (values.size() != 100)
		return false;
	std::ranges::nth_element(values, values.begin() + 98);
	return values[98] == trigger.quantile_ns();
}
}  // namespace

std::optional<v1::PlanAssignment> grant_for(causality::Repository& repo, std::string_view tenant, std::string_view id,
                                            uint64_t revision, uint64_t fence) {
	if (!fence || fence >= INT64_MAX || !revision || !is_lower_hex(id, 64))
		return {};
	auto rows = repo.artifacts(tenant, id, revision, static_cast<int64_t>(fence),
	                           causality::ArtifactKind::plan_outcome, 2);
	v1::PlanAssignment grant;
	if (rows.size() != 1 || sha256_hex(rows.front().data) != rows.front().digest ||
	    !grant.ParseFromString(rows.front().data) || grant.fence() != fence || grant.policy_epoch() != fence * 2 ||
	    grant.revision() != revision || grant.diagnosis_id() != id || grant.revoked() ||
	    grant.plan_id() !=
	            causality::plan_identifier(grant.diagnosis_id(), revision, grant.plan(), grant.policy_epoch()))
		return {};
	return grant;
}

std::optional<v1::DiagnosisRequest> capture_request(const v1::FactBatch& batch, const v1::PlanAssignment* assignment,
                                                    int64_t now, const TriggerThresholds& thresholds) {
	auto& trigger = batch.trigger();
	if (!causality::valid(trigger.target()) || trigger.history_begin_ns() <= 0 || now <= 0 ||
	    trigger.history_begin_ns() < now - 300000000000LL)
		return {};
	const v1::Event* target = nullptr;
	for (auto& e : batch.events()) {
		if (causality::key(e.id()) != causality::key(trigger.target()))
			continue;
		if (target)
			return {};
		target = &e;
	}
	if (!target || trigger.workload_class().empty() || trigger.workload_class().size() > 128 ||
	    trigger.comparison() != causality::comparison_key(*target))
		return {};
	auto latency = causality::latency_kind(*target);
	if (!target->stamp().has_normalized_ns() || target->stamp().normalized_ns() < trigger.history_begin_ns() ||
	    (latency.empty() && target->provider() != "etrace-linux" && target->provider() != "etrace.offcpu") ||
	    (latency.empty() && !target->has_wait() && !target->has_observation() &&
	     target->execution().kind() != v1::CPU_RUNNABLE))
		return {};
	auto* end = causality::end(*target);
	if (!end || !end->has_normalized_ns() || end->normalized_ns() >= now ||
	    end->normalized_ns() <= target->stamp().normalized_ns() ||
	    !causality::latency_duration_ns(*target).value_or(0) || end->normalized_ns() > INT64_MAX - 300000000000LL)
		return {};
	v1::DiagnosisRequest cmd;
	cmd.set_job_id(target->job_id());
	cmd.set_begin_ns(trigger.history_begin_ns());
	cmd.set_end_ns(end->normalized_ns() + 1);
	*cmd.mutable_target() = target->id();
	if (trigger.parent_id().empty()) {
		if (trigger.parent_revision() || assignment ||
		    (!latency.empty() ? trigger.reason() != latency
		                      : (trigger.reason() != "wait" && trigger.reason() != "p99")))
			return {};
		const bool p99 = trigger.reason() == "p99";
		const auto floor = p99                 ? thresholds.p99_ns
		                   : latency == "STEP" ? thresholds.step_ns
		                   : latency == "TTFT" ? thresholds.ttft_ns
		                   : latency == "TPOT" ? thresholds.tpot_ns
		                                       : thresholds.wait_ns;
		if (!floor || !trigger.threshold_ns() || trigger.threshold_ns() > 60000000000ULL ||
		    target->stamp().normalized_ns() < now - 60000000000LL || !trigger.capture_ref().empty() ||
		    trigger.fence() || trigger.policy_epoch() ||
		    causality::latency_duration_ns(*target).value_or(0) < std::max(floor, trigger.threshold_ns()))
			return {};
		if (p99 && (trigger.sample_count() != 100 || trigger.samples_size() != 100 ||
		            trigger.quantile_method() != "nearest_rank" ||
		            trigger.quantile_ns() < std::max(floor, trigger.threshold_ns()) ||
		            trigger.sample_window_begin_ns() <= 0 || trigger.sample_window_end_ns() > now ||
		            trigger.sample_window_end_ns() < end->normalized_ns() ||
		            trigger.sample_window_begin_ns() > target->stamp().normalized_ns() ||
		            trigger.sample_window_end_ns() - trigger.sample_window_begin_ns() > 60000000000LL ||
		            causality::key(trigger.samples(99)) != causality::key(trigger.target())))
			return {};
		if (!p99 && (trigger.samples_size() || trigger.sample_count() || trigger.quantile_ns()))
			return {};
		cmd.set_trigger_deadline_ns(end->normalized_ns() + 300000000000LL);
	} else {
		if (!assignment || trigger.reason() != "followup" || assignment->revoked() || trigger.samples_size() ||
		    trigger.capture_ref() != assignment->plan_id() || target->capture_ref() != assignment->plan_id() ||
		    trigger.policy_epoch() != assignment->policy_epoch() || trigger.fence() != assignment->fence() ||
		    target->stamp().normalized_ns() < assignment->grant_start_ns() ||
		    target->stamp().normalized_ns() < assignment->plan().target_end_ns() ||
		    (!assignment->plan().workload_class().empty() &&
		     assignment->plan().workload_class() != trigger.workload_class()) ||
		    (!assignment->plan().comparison().empty() &&
		     assignment->plan().comparison() != trigger.comparison()) ||
		    !is_lower_hex(trigger.parent_id(), 64) || assignment->diagnosis_id() != trigger.parent_id() ||
		    !trigger.parent_revision() || assignment->revision() != trigger.parent_revision() ||
		    assignment->expires_ns() <= now || assignment->round() >= 3 ||
		    (!assignment->plan().host().empty() && assignment->plan().host() != target->host_id()))
			return {};
		cmd.set_capture_ref(assignment->plan_id());
		*cmd.mutable_trials() = assignment->plan().trials();
		cmd.set_round(assignment->round() + 1);
		cmd.set_parent_id(assignment->diagnosis_id());
		cmd.set_parent_revision(assignment->revision());
		cmd.set_trigger_deadline_ns(assignment->expires_ns());
	}
	*cmd.mutable_trigger() = trigger;
	return cmd;
}
bool submit_capture(causality::Repository& repo, std::string_view tenant, const v1::FactBatch& batch, int64_t now,
                    const TriggerThresholds& thresholds) {
	if (batch.events().empty())
		return false;
	const auto& event = batch.events(0);
	v1::PlanAssignment assignment;
	const bool child = !batch.trigger().parent_id().empty();
	if (child) {
		v1::PlanRequest req;
		req.set_host_id(event.host_id());
		req.set_job_id(event.job_id());
		const auto& t = batch.trigger();
		auto grant = grant_for(repo, tenant, t.parent_id(), t.parent_revision(), t.fence());
		if (!grant || grant->plan().comparison().empty() || grant->plan().host() != event.host_id())
			return false;
		if (grant->expires_ns() <= now)
			return false;
		assignment = *grant;
		bool applied = false;
		for (auto& row : repo.artifacts(tenant, t.parent_id(), t.parent_revision(), 0,
		                                causality::ArtifactKind::plan_outcome, 256)) {
			v1::PlanOutcome outcome;
			if (!outcome.ParseFromString(row.data) || outcome.plan_id() != grant->plan_id())
				continue;
			if (outcome.state() == "APPLIED") {
				applied = true;
				assignment.set_grant_start_ns(std::max(grant->grant_start_ns(), outcome.started_ns()));
			} else if (outcome.state() != "ACCEPTED")
				return false;
		}
		if (!applied)
			throw Error("capture waiting for verified activation");

		auto current = repo.probe_plan(tenant, req);
		if (current.diagnosis_id() != assignment.diagnosis_id() ||
		    current.revision() != assignment.revision() ||
		    current.plan().SerializeAsString() != assignment.plan().SerializeAsString() ||
		    repo.cancelled(tenant, t.parent_id()))
			return false;
	}
	auto cmd = capture_request(batch, child ? &assignment : nullptr, now, thresholds);
	if (!cmd || (batch.trigger().reason() == "p99" && !verify_quantile(repo, tenant, batch.trigger(), event, now)))
		return false;
	auto id = sha256_hex(child ? "followup:" + cmd->parent_id() + ":" + event.host_id()
	                           : "trigger:" + cmd->job_id() + ":" + cmd->target().SerializeAsString());
	try {
		repo.submit(tenant, id, *cmd);
	} catch (const causality::RequestConflict&) {
		return false;
	}
	if (child && repo.cancelled(tenant, cmd->parent_id()))
		repo.cancel(tenant, id);
	return true;
}
}  // namespace etrace::collector
