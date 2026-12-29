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
	return verify_samples(input, trigger, scope);
}
}  // namespace

bool valid_delivery_correction(const v1::PlanOutcome& original, const v1::PlanOutcome& update) {
	if (original.delivery_revision() != 1 || update.delivery_revision() != 2 ||
	    original.deliveries_size() != update.deliveries_size())
		return false;
	auto expected = original;
	expected.set_delivery_revision(2);
	bool pending = false;
	uint64_t events = 0, losses = 0, bytes = 0;
	for (int i = 0; i < update.deliveries_size(); ++i) {
		const auto& initial = original.deliveries(i);
		const auto& row = update.deliveries(i);
		if (row.pending() || row.events() < initial.events() ||
		    row.events() - initial.events() > initial.pending() ||
		    row.exported_bytes() < initial.exported_bytes() || row.losses() < initial.losses() ||
		    events > UINT64_MAX - row.events() || bytes > UINT64_MAX - row.exported_bytes() ||
		    static_cast<__uint128_t>(initial.pending()) * 65536 <
		            row.exported_bytes() - initial.exported_bytes())
			return false;
		if (initial.pending()) {
			const auto unreported =
			        initial.pending() - std::min(initial.pending(), row.losses() - initial.losses());
			if (row.losses() != UINT64_MAX && row.exported_bytes() - initial.exported_bytes() < unreported)
				return false;
			pending = true;
			auto& amended = *expected.mutable_deliveries(i);
			amended.set_events(row.events());
			amended.set_losses(row.losses());
			amended.set_exported_bytes(row.exported_bytes());
			amended.clear_pending();
			causality::set_delivery_rate(amended, original.duration_ns());
		}
		events += row.events();
		bytes += row.exported_bytes();
		losses += std::min(UINT64_MAX - losses, row.losses());
	}
	expected.set_event_count(events);
	expected.set_losses(losses);
	expected.set_exported_bytes(bytes);
	return pending && expected.SerializeAsString() == update.SerializeAsString();
}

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
	const auto target = std::ranges::find_if(batch.events(), [&](const auto& e) {
		return causality::key(e.id()) == causality::key(batch.trigger().target());
	});
	if (!cmd || target == batch.events().end() ||
	    (batch.trigger().reason() == "p99" && !verify_quantile(repo, tenant, batch.trigger(), *target, now)))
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
