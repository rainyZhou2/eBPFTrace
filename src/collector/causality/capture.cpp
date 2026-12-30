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
