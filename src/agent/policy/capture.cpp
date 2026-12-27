#include "agent/policy/capture.h"
#include <algorithm>
#include "core/causality/facts.h"

namespace etrace::agent::policy {
namespace v1 = causality::v1;
namespace {
int64_t history_start(const HistoryRing& history, int64_t start) {
	int64_t begin = start;
	for (auto& event : history.snapshot())
		if (event.stamp().has_normalized_ns())
			begin = std::min(begin, event.stamp().normalized_ns());
	return std::max<int64_t>(begin, start - 60000000000LL);
}
}  // namespace
Capture::Capture(uint64_t wait_ns, uint64_t p99_ns, bool followups, SloThresholds slo)
    : wait_ns_(wait_ns), p99_ns_(p99_ns), followups_(followups), slo_(slo) {}
void Capture::arm(const v1::PlanAssignment& plan, int64_t now, const HistoryRing& history) {
	if (!followups_ || plan.round() >= 3 || !plan.revision() || plan.diagnosis_id().empty() ||
	    plan.expires_ns() <= now)
		return;
	auto begin = history_start(history, now);
	std::lock_guard lock(mutex_);
	active_ = Session{plan.diagnosis_id(), plan.revision(), begin, now, plan.expires_ns()};
}
void Capture::cancel() {
	std::lock_guard lock(mutex_);
	active_.reset();
	count_ = 0;
}
bool Capture::detect(v1::FactBatch& batch, const HistoryRing& history, int64_t now) {
	std::lock_guard lock(mutex_);
	if (active_ && active_->expiry <= now)
		active_.reset();
	if ((active_ && active_->fired) ||
	    (!active_ && ((!wait_ns_ && !p99_ns_ && !slo_.enabled()) || now < cooldown_until_)))
		return false;
	for (auto& event : batch.events()) {
		auto* finish = causality::end(event);
		const auto latency = causality::latency_kind(event);
		if ((latency.empty() && event.provider() != "etrace-linux" && event.provider() != "etrace.offcpu") ||
		    !finish ||
		    (latency.empty() && !event.has_wait() && !event.has_observation() &&
		     event.execution().kind() != v1::CPU_RUNNABLE) ||
		    !event.stamp().has_normalized_ns() || !finish->has_normalized_ns() ||
		    finish->normalized_ns() > now || event.stamp().normalized_ns() < now - 60000000000LL)
			continue;
		auto duration = causality::elapsed(event.stamp(), *finish);
		if (!duration || !*duration)
			continue;
		auto t = event.stamp().normalized_ns();
		std::string_view reason;
		if (!latency.empty()) {
			auto threshold = latency == "STEP"   ? slo_.step_ns
			                 : latency == "TTFT" ? slo_.ttft_ns
			                                     : slo_.tpot_ns;
			if (active_ || !threshold || *duration < threshold)
				continue;
			reason = latency;
		} else if (active_) {
			if (t < active_->start)
				continue;
			reason = "followup";
		} else if (wait_ns_ && *duration >= wait_ns_)
			reason = "wait";
		else if (p99_ns_) {
			if (!count_ || now - sample_start_ > 60000000000LL) {
				count_ = 0;
				sample_start_ = now;
			}
			samples_[count_++ % samples_.size()] = *duration;
			// Nearest-rank p99 of 100 exceeds the threshold when at least two samples do.
			if (count_ >= samples_.size() && *duration >= p99_ns_ &&
			    std::ranges::count_if(samples_, [&](auto n) { return n >= p99_ns_; }) >= 2)
				reason = "p99";
		}
		if (reason.empty())
			continue;
		auto* trigger = batch.mutable_trigger();
		*trigger->mutable_target() = event.id();
		trigger->set_reason(std::string(reason));
		trigger->set_history_begin_ns(active_ ? active_->begin : history_start(history, t));
		if (active_) {
			trigger->set_parent_id(active_->id);
			trigger->set_parent_revision(active_->revision);
			active_->fired = true;
		} else
			cooldown_until_ = now + 30000000000LL;
		count_ = 0;
		return true;
	}
	return false;
}
}  // namespace etrace::agent::policy
