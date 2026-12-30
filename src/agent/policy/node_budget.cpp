#include "agent/policy/node_budget.h"

#include "platform/error.h"

namespace etrace::agent::policy {

NodeBudget::NodeBudget(SessionResources limit, SessionResources reserved) : limit_(limit), reserved_(reserved) {
	if (!limit.events_per_second || !limit.export_bytes_per_second || !limit.rss_bytes || !limit.map_bytes ||
	    !limit.cpu_millis || !limit.bpf_cpu_millis || !reserved.exceeds(limit).empty())
		throw Error("invalid node capacity or reservation");
}

SessionResources NodeBudget::total(const Allocation* extra) const {
	SessionResources sum;
	std::map<std::string, SessionResources> shared;
	for (const auto& [_, a] : owners_) {
		sum += a.exclusive;
		shared[a.shared_id] = shared[a.shared_id].peak(a.shared);
	}
	for (const auto& [_, usage] : shared)
		sum += usage;
	auto observed = measured_.peak(sum);
	if (extra) {
		const auto prior = shared[extra->shared_id];
		auto peak = extra->shared.peak(prior);
		observed += SessionResources{peak.events_per_second - prior.events_per_second,
		                             peak.export_bytes_per_second - prior.export_bytes_per_second,
		                             peak.rss_bytes - prior.rss_bytes,
		                             peak.map_bytes - prior.map_bytes,
		                             peak.cpu_millis - prior.cpu_millis,
		                             peak.bpf_cpu_millis - prior.bpf_cpu_millis};
		observed += extra->exclusive;
	}
	observed += reserved_;
	return observed;
}

uint64_t NodeBudget::acquire(const std::string& owner, SessionResources exclusive, std::string shared_id,
                             SessionResources shared) {
	std::lock_guard lock(mutex_);
	if (owner.empty() || owners_.contains(owner) || generation_ == UINT64_MAX)
		throw Error("node allocation owner conflict");
	Allocation extra{generation_ + 1, exclusive, shared_id.empty() ? "owner:" + owner : "shared:" + shared_id,
	                 shared};
	if (auto field = total(&extra).exceeds(limit_); !field.empty())
		throw Error("node capacity exceeded: " + std::string(field));
	owners_.emplace(owner, std::move(extra));
	return ++generation_;
}
bool NodeBudget::release(const std::string& owner, uint64_t generation) {
	std::lock_guard lock(mutex_);
	auto it = owners_.find(owner);
	if (it == owners_.end() || it->second.generation != generation)
		return false;
	owners_.erase(it);
	return true;
}
void NodeBudget::observe(SessionResources measured) {
	std::lock_guard lock(mutex_);
	measured_ = measured;
}
SessionResources NodeBudget::committed() const {
	std::lock_guard lock(mutex_);
	return total();
}

}  // namespace etrace::agent::policy
