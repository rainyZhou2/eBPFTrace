#include "agent/policy/capture.h"
#include <algorithm>
#include <array>
#include "analysis/probe_plan.h"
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
void ProbeAccounting::start(const v1::PlanAssignment& grant) {
	std::lock_guard lock(mutex_);
	id_ = grant.plan_id();
	sources_.assign(grant.plan().sources().begin(), grant.plan().sources().end());
	counts_ = {};
}

void ProbeAccounting::bind(v1::Event& event) {
	std::lock_guard lock(mutex_);
	if (std::ranges::find(sources_, event.probe_source()) != sources_.end())
		event.set_capture_ref(id_);
}

void ProbeAccounting::record(const v1::FactBatch& batch, Delivery stage) {
	std::lock_guard lock(mutex_);
	if (id_.empty())
		return;
	for (const auto& e : batch.events()) {
		if (e.capture_ref() != id_ || std::ranges::find(sources_, e.probe_source()) == sources_.end())
			continue;
		if (stage == Delivery::lost)
			++counts_.losses;
		else if (stage == Delivery::exported)
			counts_.bytes += e.ByteSizeLong();
		else if (e.has_gap())
			++counts_.losses;
		else
			++counts_.events;
	}
}

ProbeCounts ProbeAccounting::finish(const std::string& id) {
	std::lock_guard lock(mutex_);
	if (id_ != id)
		return {};
	id_.clear();
	sources_.clear();
	return counts_;
}

Capture::Capture(uint64_t wait_ns, uint64_t p99_ns, bool followups, SloThresholds slo, std::string workload)
    : wait_ns_(wait_ns), p99_ns_(p99_ns), followups_(followups), slo_(slo), workload_(std::move(workload)) {}
void Capture::arm(const v1::PlanAssignment& plan, int64_t now, const HistoryRing& history) {
	if ((!plan.plan_id().empty() && plan.plan().comparison().empty()) || !followups_ || plan.round() >= 3 ||
	    !plan.revision() || plan.diagnosis_id().empty() || plan.expires_ns() <= now)
		return;
	auto begin = history_start(history, now);
	std::lock_guard lock(mutex_);
	active_ = Session{
	        plan.diagnosis_id(),      plan.revision(),     begin,       now, plan.expires_ns(), plan.plan_id(),
	        plan.plan().comparison(), plan.policy_epoch(), plan.fence()};
	samples_.clear();
}
void Capture::cancel() {
	std::lock_guard lock(mutex_);
	active_.reset();
	samples_.clear();
}
bool Capture::detect(v1::FactBatch& batch, const HistoryRing& history, int64_t now) {
	for (auto& event : *batch.mutable_events()) {
		if (event.provider() == "etrace-linux" || event.provider() == "etrace.offcpu" ||
		    !causality::latency_kind(event).empty())
			event.set_workload_class(workload_.empty() ? "unclassified" : workload_);
	}
	std::lock_guard lock(mutex_);
	if (active_ && active_->expiry <= now)
		active_.reset();
	if ((active_ && active_->fired) ||
	    (!active_ && ((!wait_ns_ && !p99_ns_ && !slo_.enabled()) || now < cooldown_until_)))
		return false;
	auto eligible = [now](const v1::Event& event) -> std::optional<uint64_t> {
		auto* finish = causality::end(event);
		const auto latency = causality::latency_kind(event);
		if ((latency.empty() && event.provider() != "etrace-linux" && event.provider() != "etrace.offcpu") ||
		    !finish ||
		    (latency.empty() && !event.has_wait() && !event.has_observation() &&
		     event.execution().kind() != v1::CPU_RUNNABLE) ||
		    !event.stamp().has_normalized_ns() || !finish->has_normalized_ns() ||
		    finish->normalized_ns() > now || event.stamp().normalized_ns() < now - 60000000000LL)
			return {};
		auto duration = causality::latency_duration_ns(event);
		if (!duration || !*duration)
			return {};
		return duration;
	};
	if (!active_ && p99_ns_) {
		for (const auto& event : batch.events()) {
			auto duration = eligible(event);
			if (!duration || !causality::latency_kind(event).empty())
				continue;
			const auto t = event.stamp().normalized_ns();
			const auto group = causality::comparison_key(event);
			if (!samples_.contains(group) && samples_.size() >= 32) {
				const auto oldest = std::ranges::min_element(
				        samples_, {}, [](const auto& entry) { return entry.second.back().time; });
				samples_.erase(oldest);
			}
			auto& samples = samples_[group];
			std::erase_if(samples, [now](const auto& sample) { return sample.time < now - 60000000000LL; });
			if (std::ranges::any_of(samples, [&](const auto& sample) {
				    return causality::key(sample.id) == causality::key(event.id());
			    }))
				continue;
			const auto pos = std::ranges::lower_bound(
			        samples, std::pair{t, causality::key(event.id())}, {},
			        [](const Sample& s) { return std::pair{s.time, causality::key(s.id)}; });
			samples.insert(pos, {t, *duration, event.id()});
			if (samples.size() > 100)
				samples.pop_front();
		}
	}
	for (auto& event : *batch.mutable_events()) {
		auto duration = eligible(event);
		if (!duration)
			continue;
		const auto latency = causality::latency_kind(event);
		const auto t = event.stamp().normalized_ns();
		std::string_view reason;
		uint64_t threshold = 0, quantile = 0;
		const std::deque<Sample>* selected = nullptr;
		if (active_) {
			if (t < active_->start || event.ByteSizeLong() > 65536 - 68 ||
			    (active_->comparison.empty() ? !latency.empty()
			                                 : causality::comparison_key(event) != active_->comparison))
				continue;
			reason = "followup";
		} else if (!latency.empty()) {
			threshold = latency == "STEP" ? slo_.step_ns : latency == "TTFT" ? slo_.ttft_ns : slo_.tpot_ns;
			if (!threshold || *duration < threshold)
				continue;
			reason = latency;
		} else if (wait_ns_ && *duration >= wait_ns_) {
			threshold = wait_ns_;
			reason = "wait";
		} else if (p99_ns_) {
			const auto group = samples_.find(causality::comparison_key(event));
			if (group == samples_.end() || group->second.size() != 100 || *duration < p99_ns_)
				continue;
			const auto& samples = group->second;
			if (causality::key(samples.back().id) != causality::key(event.id()))
				continue;
			selected = &samples;
			std::array<uint64_t, 100> sorted;
			std::ranges::transform(samples, sorted.begin(), &Sample::duration);
			std::ranges::nth_element(sorted, sorted.begin() + 98);
			quantile = sorted[98];
			threshold = p99_ns_;
			if (quantile >= threshold)
				reason = "p99";
		}
		if (reason.empty())
			continue;
		auto* trigger = batch.mutable_trigger();
		*trigger->mutable_target() = event.id();
		trigger->set_reason(std::string(reason));
		trigger->set_threshold_ns(threshold);
		trigger->set_comparison(causality::comparison_key(event));
		trigger->set_workload_class(event.workload_class());
		if (quantile && selected) {
			trigger->set_quantile_method("nearest_rank");
			trigger->set_quantile_ns(quantile);
			trigger->set_sample_window_begin_ns(
			        std::ranges::min_element(*selected, {}, &Sample::time)->time);
			trigger->set_sample_window_end_ns(now);
			trigger->set_sample_count(selected->size());
			for (const auto& sample : *selected)
				*trigger->add_samples() = sample.id;
		}
		trigger->set_history_begin_ns(active_ ? active_->begin : history_start(history, t));
		if (active_) {
			trigger->set_parent_id(active_->id);
			trigger->set_parent_revision(active_->revision);
			trigger->set_policy_epoch(active_->epoch);
			trigger->set_fence(active_->fence);
			trigger->set_capture_ref(active_->ref);
			event.set_capture_ref(active_->ref);
			active_->fired = true;
		} else
			cooldown_until_ = now + 30000000000LL;
		samples_.clear();
		return true;
	}
	return false;
}
}  // namespace etrace::agent::policy
