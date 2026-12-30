#include "recorder/followup.h"

#include <google/protobuf/json/json.h>
#include <algorithm>

#include "recorder/validate.h"

namespace etrace::recorder::internal {
namespace {
bool same(const causality::v1::EventId& a, const causality::v1::EventId& b) {
	return a.sequence() == b.sequence() && a.source_instance() == b.source_instance();
}
}  // namespace

Followup::Followup(const pb::CaptureMetadata& metadata) : metadata_(metadata) {
	if (!metadata.target().empty())
		validation::check(google::protobuf::json::JsonStringToMessage(metadata.target(), &target_).ok(),
		                  "invalid incident target");
}

bool Followup::is_parent(const causality::v1::FactBatch& batch) const {
	return target_.sequence() && batch.has_trigger() && same(batch.trigger().target(), target_);
}

void Followup::observe(const causality::v1::FactBatch& batch) {
	if (!batch.has_trigger() || !target_.sequence())
		return;
	const auto& trigger = batch.trigger();
	const bool parent = is_parent(batch);
	if (!parent && trigger.parent_id() != metadata_.incident_id())
		return;
	auto it = std::ranges::find_if(batch.events(), [&](const auto& e) { return same(e.id(), trigger.target()); });
	if (it == batch.events().end() || it->host_id() != metadata_.host_id() || it->job_id() != metadata_.job_id() ||
	    trigger.comparison().empty()) {
		conflict_ = true;
		return;
	}
	if (parent) {
		comparison_ = trigger.comparison();
		return;
	}
	if (trigger.reason() != "followup" || trigger.capture_ref() != it->capture_ref() ||
	    !it->stamp().has_normalized_ns() || !child_.parent_id().empty()) {
		conflict_ = true;
		return;
	}
	child_ = trigger;
	begin_ = it->stamp().normalized_ns();
	const auto& end = it->has_wait() ? it->wait().end() : it->observation().end();
	end_ = end.normalized_ns();
}

void Followup::receipt(std::string_view bytes) {
	if (!target_.sequence())
		return;
	pb::PlanJournal journal;
	validation::parse(journal, bytes);
	if (journal.outcome().empty())
		return;
	causality::v1::PlanOutcome receipt;
	validation::parse(receipt, journal.outcome());
	if (receipt.diagnosis_id() != metadata_.incident_id() || receipt.host() != metadata_.host_id() ||
	    receipt.job_id() != metadata_.job_id())
		return;
	if (receipt.state() == "APPLIED") {
		if (!activation_.plan_id().empty())
			conflict_ = true;
		activation_ = std::move(receipt);
	} else if (receipt.state() == "EXPIRED" || receipt.state() == "REVOKED" || receipt.state() == "FAILED") {
		if (!terminal_.plan_id().empty() &&
		    (receipt.plan_id() != terminal_.plan_id() || receipt.state() != terminal_.state() ||
		     receipt.stopped_ns() != terminal_.stopped_ns()))
			conflict_ = true;
		if (terminal_.plan_id().empty() || receipt.delivery_revision() > terminal_.delivery_revision())
			terminal_ = std::move(receipt);
	}
}

bool Followup::settled() const {
	if (conflict_ || comparison_.empty() || !activation_.revision() || !activation_.fence() ||
	    activation_.fence() >= INT64_MAX || activation_.policy_epoch() != activation_.fence() * 2 ||
	    activation_.active_probes().empty() || activation_.active_probes_size() > 8 ||
	    terminal_.state() != "EXPIRED" || !terminal_.delivery_revision() ||
	    terminal_.plan_id() != activation_.plan_id() || terminal_.revision() != activation_.revision() ||
	    terminal_.policy_epoch() != activation_.policy_epoch() || terminal_.fence() != activation_.fence() ||
	    activation_.started_ns() <= 0 || activation_.started_ns() != terminal_.started_ns() ||
	    terminal_.stopped_ns() <= terminal_.started_ns() || terminal_.losses() ||
	    terminal_.deliveries_size() != activation_.active_probes_size())
		return false;
	return std::ranges::all_of(activation_.active_probes(), [&](const auto& source) {
		return std::ranges::any_of(terminal_.deliveries(), [&](const auto& d) {
			return d.source() == source && !d.pending() && !d.losses();
		});
	});
}

void Followup::write(ArchiveWriter& out) const {
	if (activation_.plan_id().empty())
		return;
	pb::PlanJournal row;
	row.set_plan_id(activation_.plan_id());
	row.set_correction_seq(terminal_.delivery_revision());
	row.set_event_kind("recurrence_unknown");
	const auto& meta = out.metadata();
	if (settled() && !meta.interrupted() &&
	    std::ranges::all_of(meta.gaps(), [](const auto& gap) { return gap == "history_clipped"; })) {
		if (child_.parent_id().empty())
			row.set_event_kind("no_recurrence");
		else if (child_.parent_revision() == activation_.revision() &&
		         child_.capture_ref() == activation_.plan_id() && child_.comparison() == comparison_ &&
		         child_.policy_epoch() == activation_.policy_epoch() && child_.fence() == activation_.fence() &&
		         begin_ >= activation_.started_ns() && end_ > begin_ && end_ <= terminal_.stopped_ns())
			row.set_event_kind("recurrence_observed");
	}
	out.append(pb::PLAN_JOURNAL, row.SerializeAsString(), row.plan_id(), "followup");
}
}  // namespace etrace::recorder::internal
