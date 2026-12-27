#include "collector/causality/capture.h"
#include <algorithm>
#include "core/causality/facts.h"
#include "platform/digest.h"
#include "platform/hex.h"

namespace etrace::collector {
namespace v1 = causality::v1;
std::optional<v1::DiagnosisRequest> capture_request(const v1::FactBatch& batch, const v1::PlanAssignment* assignment,
                                                    int64_t now) {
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
	if (!target)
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
	    !causality::elapsed(target->stamp(), *end).value_or(0) || end->normalized_ns() > INT64_MAX - 300000000000LL)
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
		cmd.set_trigger_deadline_ns(end->normalized_ns() + 300000000000LL);
	} else {
		if (!latency.empty() || !assignment || trigger.reason() != "followup" ||
		    !is_lower_hex(trigger.parent_id(), 64) || assignment->diagnosis_id() != trigger.parent_id() ||
		    !trigger.parent_revision() || assignment->revision() != trigger.parent_revision() ||
		    assignment->expires_ns() <= now || assignment->round() >= 3 ||
		    (!assignment->plan().host().empty() && assignment->plan().host() != target->host_id()))
			return {};
		cmd.set_round(assignment->round() + 1);
		cmd.set_parent_id(assignment->diagnosis_id());
		cmd.set_parent_revision(assignment->revision());
		cmd.set_trigger_deadline_ns(assignment->expires_ns());
	}
	return cmd;
}
bool submit_capture(causality::Repository& repo, std::string_view tenant, const v1::FactBatch& batch, int64_t now) {
	if (batch.events().empty())
		return false;
	const auto& event = batch.events(0);
	v1::PlanAssignment assignment;
	const bool child = !batch.trigger().parent_id().empty();
	if (child) {
		v1::PlanRequest req;
		req.set_host_id(event.host_id());
		req.set_job_id(event.job_id());
		assignment = repo.probe_plan(tenant, req);
		if (!assignment.has_plan() || assignment.plan().host() != event.host_id())
			return false;
	}
	auto cmd = capture_request(batch, child ? &assignment : nullptr, now);
	if (!cmd)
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
