#include "agent/policy/capture.h"
#include <algorithm>
#include <array>
#include <utility>
#include "analysis/probe_plan.h"
#include "core/causality/facts.h"
#include "platform/digest.h"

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
void ProbeAccounting::start(const v1::PlanAssignment& grant, const v1::CapabilitySnapshot& catalog) {
	std::lock_guard lock(mutex_);
	id_ = grant.plan_id();
	closing_ = false;
	versions_.clear();
	for (const auto& source : catalog.sources())
		versions_.emplace(source.name(), source.version());
	counts_ = {};
	for (const auto& source : grant.plan().sources())
		counts_.deliveries[source].set_source(source);
}

void ProbeAccounting::bind(v1::Event& event) {
	std::lock_guard lock(mutex_);
	auto it = counts_.deliveries.find(event.probe_source());
	if (!closing_ && it != counts_.deliveries.end()) {
		event.set_capture_ref(id_);
		auto version = versions_.find(event.probe_source());
		if (version != versions_.end())
			event.set_probe_version(version->second);
		it->second.set_pending(it->second.pending() + 1);
	}
}

void ProbeAccounting::reject(const std::string& id, const std::string& source) {
	std::lock_guard lock(mutex_);
	if (id != id_)
		return;
	auto it = counts_.deliveries.find(source);
	if (it == counts_.deliveries.end() || !it->second.pending())
		return;
	auto& delivery = it->second;
	delivery.set_pending(delivery.pending() - 1);
	if (delivery.losses() < UINT64_MAX)
		delivery.set_losses(delivery.losses() + 1);
	if (closing_)
		drained_.notify_all();
}

void ProbeAccounting::record(const v1::FactBatch& batch, Delivery stage) {
	std::lock_guard lock(mutex_);
	if (id_.empty())
		return;
	for (const auto& e : batch.events()) {
		auto it = counts_.deliveries.find(e.probe_source());
		if (e.capture_ref() != id_ || it == counts_.deliveries.end())
			continue;
		auto& delivery = it->second;
		if (stage != Delivery::persisted && delivery.pending())
			delivery.set_pending(delivery.pending() - 1);
		if (stage == Delivery::exported) {
			delivery.set_exported_bytes(delivery.exported_bytes() + e.ByteSizeLong());
		} else if (stage == Delivery::persisted && e.has_gap()) {
			const auto first = e.gap().first_missing(), last = e.gap().last_missing();
			const auto lost = first && last >= first ? last - first + 1 : 1;
			delivery.set_losses(delivery.losses() + std::min(UINT64_MAX - delivery.losses(), lost));
		} else if (stage == Delivery::lost) {
			if (delivery.losses() < UINT64_MAX)
				delivery.set_losses(delivery.losses() + 1);
		} else {
			delivery.set_events(delivery.events() + 1);
		}
	}
	if (closing_)
		drained_.notify_all();
}

ProbeCounts ProbeAccounting::finish(const std::string& id) {
	std::unique_lock lock(mutex_);
	if (id_ != id || closing_)
		return {};
	closing_ = true;
	drained_.wait_for(lock, std::chrono::milliseconds(750), [&] {
		return std::ranges::all_of(counts_.deliveries, [](const auto& item) { return !item.second.pending(); });
	});
	for (const auto& [_, delivery] : counts_.deliveries) {
		counts_.events += delivery.events();
		counts_.losses += std::min(UINT64_MAX - counts_.losses, delivery.losses());
		counts_.bytes += delivery.exported_bytes();
	}
	id_.clear();
	return std::exchange(counts_, {});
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
void Capture::classify(v1::FactBatch& batch, int64_t now) {
	constexpr int64_t ttl = 60000000000LL;
	constexpr size_t maximum = 4096;
	auto trace = [](const v1::Event& e) {
		return e.trace_id().empty() ? std::string{} : "t" + e.trace_id() + e.span_id();
	};
	auto remember = [&](const std::string& key, const std::string& digest) {
		if (key.empty() || now > INT64_MAX - ttl)
			return;
		if (cohorts_.size() >= maximum && !cohorts_.contains(key))
			cohorts_.erase(cohorts_.begin());
		auto [it, fresh] = cohorts_.try_emplace(key, Cohort{digest, now + ttl});
		if (!fresh && it->second.expires <= now)
			it->second = {digest, now + ttl};
		else if (!fresh && it->second.digest != digest)
			it->second.digest.clear();
	};
	for (const auto& event : batch.events()) {
		if (event.has_workload_phase()) {
			const auto& w = event.workload_phase();
			const auto cohort = causality::workload_shape(w);
			remember(trace(event), cohort);
			if (w.has_boundary_ref())
				remember("b" + w.boundary_ref().SerializeAsString(), cohort);
		} else if (event.has_batch_membership() && event.batch_membership().has_boundary_ref()) {
			const auto& m = event.batch_membership();
			remember("m" + m.boundary_ref().SerializeAsString(),
			         sha256_hex(m.phase() + "/" + std::to_string(m.members_size())));
		}
	}
	for (auto& event : *batch.mutable_events()) {
		if (event.provider() != "etrace-linux" && event.provider() != "etrace.offcpu" &&
		    causality::latency_kind(event).empty())
			continue;
		event.set_workload_class(workload_.empty() ? "unclassified" : workload_);
		if (cohorts_.empty())
			continue;
		std::string shape;
		auto id = event.id().SerializeAsString();
		bool ambiguous = false;
		for (const auto& key : {"b" + id, trace(event), "m" + id}) {
			const auto it = cohorts_.find(key);
			if (it == cohorts_.end() || it->second.expires <= now)
				continue;
			const auto& value = it->second.digest;
			if (value.empty() || (key.starts_with("t") && !shape.empty() && shape != value))
				ambiguous = true;
			else if (value != shape)
				shape += value;
		}
		if (ambiguous)
			event.set_workload_cohort(sha256_hex("ambiguous/" + id));
		else if (!shape.empty())
			event.set_workload_cohort(sha256_hex(shape));
	}
}

bool Capture::detect(v1::FactBatch& batch, const HistoryRing& history, int64_t now) {
	std::lock_guard lock(mutex_);
	classify(batch, now);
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
