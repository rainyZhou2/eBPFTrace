#include "core/causality/trigger_validation.h"

#include <algorithm>
#include <map>
#include <vector>

#include "analysis/probe_plan.h"
#include "core/causality/facts.h"
#include "platform/hex.h"

namespace etrace::causality {
bool verify_samples(const v1::WindowInput& input, const v1::CaptureTrigger& trigger, const v1::Event& scope) {
	if (input.truncated() || trigger.samples_size() != 100 || !causality::comparable_workload(scope) ||
	    causality::comparison_key(scope) != trigger.comparison())
		return false;
	using SampleKey = std::pair<int64_t, causality::EventKey>;
	std::map<SampleKey, uint64_t> samples;
	std::map<causality::EventKey, const v1::Event*> distinct;
	for (const auto& event : input.events()) {
		if (event.host_id() != scope.host_id() || event.job_id() != scope.job_id() ||
		    (event.provider() != "etrace-linux" && event.provider() != "etrace.offcpu") ||
		    (!event.has_wait() && !event.has_observation() && event.execution().kind() != v1::CPU_RUNNABLE))
			continue;
		const auto id = causality::key(event.id());
		auto [entry, added] = distinct.emplace(id, &event);
		if (!added) {
			if (entry->second->SerializeAsString() != event.SerializeAsString())
				return false;
			continue;
		}
		const auto* finish = causality::end(event);
		const auto duration = causality::latency_duration_ns(event).value_or(0);
		if (!duration || !finish || !event.stamp().has_normalized_ns() || !finish->has_normalized_ns() ||
		    event.stamp().normalized_ns() < trigger.sample_window_begin_ns() ||
		    finish->normalized_ns() > trigger.sample_window_end_ns() ||
		    !causality::comparable_workload(event) || event.workload_class() != trigger.workload_class() ||
		    causality::comparison_key(event) != trigger.comparison())
			continue;
		samples.emplace(SampleKey{event.stamp().normalized_ns(), id}, duration);
		if (samples.size() > 100)
			samples.erase(samples.begin());
	}
	if (samples.size() != 100 || samples.begin()->first.first != trigger.sample_window_begin_ns())
		return false;
	std::vector<uint64_t> values;
	for (const auto& [sample, duration] : samples) {
		const auto& ref = trigger.samples(static_cast<int>(values.size()));
		if (!causality::valid(ref) || sample.second != causality::key(ref))
			return false;
		values.push_back(duration);
	}
	std::ranges::nth_element(values, values.begin() + 98);
	return values[98] == trigger.quantile_ns();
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
	if (!target || (!target->workload_class().empty() && target->workload_class() != trigger.workload_class()) ||
	    trigger.workload_class().empty() || trigger.workload_class().size() > 128 ||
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
		if (p99 && (!causality::comparable_workload(*target) || trigger.sample_count() != 100 ||
		            trigger.samples_size() != 100 || trigger.quantile_method() != "nearest_rank" ||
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
		    (!assignment->plan_id().empty() && !causality::comparable_workload(*target)) ||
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
		for (auto& trial : *cmd.mutable_trials()) {
			if ((!trial.host().empty() && trial.host() != target->host_id()) || trial.has_evidence() ||
			    trial.has_dependent())
				return {};
			trial.set_host(target->host_id());
		}
		cmd.set_round(assignment->round() + 1);
		cmd.set_parent_id(assignment->diagnosis_id());
		cmd.set_parent_revision(assignment->revision());
		cmd.set_trigger_deadline_ns(assignment->expires_ns());
	}
	*cmd.mutable_trigger() = trigger;
	return cmd;
}
}  // namespace etrace::causality
