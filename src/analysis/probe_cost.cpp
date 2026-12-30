#include "analysis/probe_cost.h"
#include <algorithm>
#include <set>

namespace etrace::causality {
namespace {
bool complete(const v1::ProbeCost& c) {
	return c.has_user_cpu_ppm() && c.has_bpf_cpu_ppm() && c.has_rss_bytes() && c.has_map_bytes() &&
	       c.has_export_bytes_per_second() && c.has_queue_ppm() && c.has_latency_ns() && c.queue_ppm() <= 1000000;
}
std::array<uint64_t, 7> values(const v1::ProbeCost& c) {
	return {c.user_cpu_ppm(), c.bpf_cpu_ppm(), c.rss_bytes(), c.map_bytes(), c.export_bytes_per_second(),
	        c.queue_ppm(),    c.latency_ns()};
}
}  // namespace
ProbeBudget::ProbeBudget(const v1::CapabilitySnapshot& catalog)
    : profile_(catalog.has_profile() ? &catalog.profile() : nullptr) {
	if (!profile_)
		return;
	const auto& p = *profile_;
	valid_ = false;
	if (!complete(p.allowance()) || p.sources_size() > 32 || !p.sources_size() || p.ByteSizeLong() > 32768)
		return;
	for (const auto* s : {&p.kernel(), &p.workload(), &p.version(), &p.job_id()})
		if (s->empty() || s->size() > 128)
			return;
	std::set<std::string_view> names;
	for (const auto& e : p.sources()) {
		if (!complete(e.cost()) || e.name().empty() || e.name().size() > 64 || e.version().empty() ||
		    e.version().size() > 128 || e.gap().size() > 128 || !names.insert(e.name()).second ||
		    e.resolved() > e.attempts() || (e.attempts() && e.gap().empty()))
			return;
	}
	limit_ = values(p.allowance());
	valid_ = true;
}
const v1::SourceEstimate* ProbeBudget::estimate(const v1::SourceCapability& source) const {
	if (profile_)
		for (const auto& e : profile_->sources())
			if (e.name() == source.name() && e.version() == source.version())
				return &e;
	return nullptr;
}
bool ProbeBudget::charge(const v1::SourceCapability& source) {
	if (!profile_)
		return true;
	const auto* e = estimate(source);
	if (!valid_ || !e)
		return false;
	const auto v = values(e->cost());
	for (size_t i = 0; i < v.size(); ++i)
		if (v[i] > limit_[i] - used_[i])
			return false;
	for (size_t i = 0; i < v.size(); ++i)
		used_[i] += v[i];
	return true;
}
uint32_t ProbeBudget::resolution_ppm(const v1::SourceCapability& source, std::string_view gap) const {
	const auto* e = estimate(source);
	if (!e || e->attempts() < 30 || e->gap() != gap)
		return 1000000;
	return 1000000ULL * e->resolved() / e->attempts();
}
uint64_t ProbeBudget::normalized_delta(const ProbeBudget& base) const {
	uint64_t sum = 0;
	for (size_t i = 0; i < used_.size(); ++i) {
		const auto delta = used_[i] - base.used_[i];
		if (delta)
			sum += static_cast<__uint128_t>(delta) * 1000000 / (limit_[i] - base.used_[i]);
	}
	return sum;
}
double ProbeBudget::bottleneck_delta(const ProbeBudget& base) const {
	double largest = 0;
	for (size_t i = 0; i < used_.size(); ++i) {
		if (used_[i] > base.used_[i])
			largest = std::max(largest,
			                   static_cast<double>(used_[i] - base.used_[i]) / (limit_[i] - base.used_[i]));
	}
	return largest;
}
v1::ProbeCost ProbeBudget::total() const {
	v1::ProbeCost c;
	c.set_user_cpu_ppm(used_[0]);
	c.set_bpf_cpu_ppm(used_[1]);
	c.set_rss_bytes(used_[2]);
	c.set_map_bytes(used_[3]);
	c.set_export_bytes_per_second(used_[4]);
	c.set_queue_ppm(used_[5]);
	c.set_latency_ns(used_[6]);
	return c;
}
}  // namespace etrace::causality
