#include "core/causality/admission_plan.h"

#include <algorithm>
#include <limits>
#include <set>
#include <tuple>

namespace etrace::causality {
namespace {

std::string effective_rack_domain(const StormCandidate& c) {
	const std::string rack = c.rack_id.empty() ? "unknown_fault_domain" : c.rack_id;
	return c.cluster_uid + "/" + rack;
}

uint64_t ceil_div(uint64_t value, uint64_t unit) noexcept {
	if (unit == 0 || value == 0)
		return 0;
	return value / unit + (value % unit != 0 ? 1 : 0);
}

}  // namespace

bool ResourceVector::fits_within(const ResourceVector& available) const noexcept {
	return cpu_millicores <= available.cpu_millicores && memory_bytes <= available.memory_bytes &&
	       events_per_second <= available.events_per_second && bytes_per_second <= available.bytes_per_second;
}

void ResourceVector::add_from(const ResourceVector& other) noexcept {
	auto sat32 = [](uint32_t a, uint32_t b) noexcept {
		return b > std::numeric_limits<uint32_t>::max() - a ? std::numeric_limits<uint32_t>::max() : a + b;
	};
	auto sat64 = [](uint64_t a, uint64_t b) noexcept {
		return b > std::numeric_limits<uint64_t>::max() - a ? std::numeric_limits<uint64_t>::max() : a + b;
	};
	cpu_millicores = sat32(cpu_millicores, other.cpu_millicores);
	memory_bytes = sat64(memory_bytes, other.memory_bytes);
	events_per_second = sat32(events_per_second, other.events_per_second);
	bytes_per_second = sat64(bytes_per_second, other.bytes_per_second);
}

void ResourceVector::subtract_from(ResourceVector& available) const noexcept {
	available.cpu_millicores =
	        available.cpu_millicores > cpu_millicores ? available.cpu_millicores - cpu_millicores : 0;
	available.memory_bytes = available.memory_bytes > memory_bytes ? available.memory_bytes - memory_bytes : 0;
	available.events_per_second =
	        available.events_per_second > events_per_second ? available.events_per_second - events_per_second : 0;
	available.bytes_per_second =
	        available.bytes_per_second > bytes_per_second ? available.bytes_per_second - bytes_per_second : 0;
}

bool can_admit_candidate(const StormCandidate& candidate, const HierarchicalLimits& limits,
                         const DomainOccupancy& occupancy) {
	if (candidate.tenant.empty() || candidate.cluster_uid.empty() || candidate.host_id.empty() ||
	    candidate.request_id.empty())
		return false;
	if (occupancy.global_used >= limits.global)
		return false;
	if (const auto it = occupancy.cluster_used.find(candidate.cluster_uid);
	    it != occupancy.cluster_used.end() && it->second >= limits.cluster)
		return false;

	const auto primary_domain = effective_rack_domain(candidate);
	if (const auto it = occupancy.domain_used.find(primary_domain);
	    it != occupancy.domain_used.end() && it->second >= limits.rack)
		return false;
	for (const auto& extra : candidate.extra_fault_domains) {
		const std::string key = candidate.cluster_uid + "/" + extra;
		if (const auto it = occupancy.domain_used.find(key);
		    it != occupancy.domain_used.end() && it->second >= limits.rack)
			return false;
	}

	if (const auto it = occupancy.tenant_cluster_used.find({candidate.cluster_uid, candidate.tenant});
	    it != occupancy.tenant_cluster_used.end() && it->second >= limits.tenant_in_cluster)
		return false;

	const std::string host_key = candidate.cluster_uid + "/" + candidate.host_id;
	if (const auto it = occupancy.host_used.find(host_key);
	    it != occupancy.host_used.end() && it->second >= limits.host)
		return false;

	ResourceVector projected = candidate.resources;
	if (const auto it = occupancy.host_resources_used.find(host_key); it != occupancy.host_resources_used.end())
		projected.add_from(it->second);
	return projected.fits_within(limits.host_resource_cap);
}

void apply_candidate_occupancy(const StormCandidate& candidate, DomainOccupancy& occupancy) {
	++occupancy.global_used;
	++occupancy.cluster_used[candidate.cluster_uid];
	++occupancy.domain_used[effective_rack_domain(candidate)];
	for (const auto& extra : candidate.extra_fault_domains)
		++occupancy.domain_used[candidate.cluster_uid + "/" + extra];
	++occupancy.tenant_cluster_used[{candidate.cluster_uid, candidate.tenant}];
	const std::string host_key = candidate.cluster_uid + "/" + candidate.host_id;
	++occupancy.host_used[host_key];
	occupancy.host_resources_used[host_key].add_from(candidate.resources);
}

std::vector<StormCandidate> plan_hierarchical_admissions(std::span<const StormCandidate> requests,
                                                         const HierarchicalLimits& limits, DomainOccupancy occupancy,
                                                         const std::map<std::string, uint32_t>& tenant_weights) {
	using MergeKey = std::tuple<std::string, std::string, std::string, std::string, int64_t, std::string>;
	std::map<MergeKey, StormCandidate> deduped;
	for (const auto& req : requests) {
		MergeKey mkey{req.tenant,      req.job_attempt, req.cause_family, effective_rack_domain(req),
		              req.time_bucket, req.host_id};
		auto [it, inserted] = deduped.emplace(mkey, req);
		if (!inserted) {
			if (std::tie(req.wait_rounds, req.score) > std::tie(it->second.wait_rounds, it->second.score)) {
				auto merged_targets = std::move(it->second.affected_targets);
				it->second = req;
				it->second.affected_targets.insert(it->second.affected_targets.end(),
				                                   merged_targets.begin(), merged_targets.end());
			} else {
				it->second.affected_targets.insert(it->second.affected_targets.end(),
				                                   req.affected_targets.begin(),
				                                   req.affected_targets.end());
			}
		}
	}

	std::map<std::string, std::vector<StormCandidate>> by_tenant;
	for (auto& [_, cand] : deduped)
		by_tenant[cand.tenant].push_back(std::move(cand));

	std::set<std::string> covered_domains;
	for (const auto& [dom, count] : occupancy.domain_used) {
		if (count > 0)
			covered_domains.insert(dom);
	}

	for (auto& [_, list] : by_tenant) {
		std::ranges::sort(list, [](const StormCandidate& a, const StormCandidate& b) {
			const double pa = a.score + static_cast<double>(a.wait_rounds);
			const double pb = b.score + static_cast<double>(b.wait_rounds);
			if (pa != pb)
				return pa > pb;
			return a.request_id < b.request_id;
		});
	}

	std::map<std::string, size_t> cursors;
	std::vector<StormCandidate> admitted;
	bool progressed = true;
	while (progressed && occupancy.global_used < limits.global) {
		progressed = false;
		for (auto& [tenant, list] : by_tenant) {
			const uint32_t quota_turns = [&] {
				const auto wit = tenant_weights.find(tenant);
				return wit == tenant_weights.end() ? 1U : std::max<uint32_t>(1U, wit->second);
			}();
			for (uint32_t turn = 0; turn < quota_turns; ++turn) {
				size_t& cur = cursors[tenant];
				size_t best_idx = list.size();
				for (size_t i = cur; i < list.size(); ++i) {
					if (!can_admit_candidate(list[i], limits, occupancy))
						continue;
					if (!covered_domains.contains(effective_rack_domain(list[i]))) {
						best_idx = i;
						break;
					}
					if (best_idx == list.size())
						best_idx = i;
				}
				if (best_idx == list.size())
					break;
				if (best_idx != cur)
					std::swap(list[cur], list[best_idx]);
				apply_candidate_occupancy(list[cur], occupancy);
				covered_domains.insert(effective_rack_domain(list[cur]));
				admitted.push_back(list[cur]);
				++cur;
				progressed = true;
			}
		}
	}
	return admitted;
}

TenantCreditScheduler::TenantCreditScheduler(uint64_t quantum, uint64_t byte_unit, uint64_t cpu_us_unit,
                                             uint64_t event_unit)
    : quantum_(std::max<uint64_t>(1, quantum)),
      byte_unit_(std::max<uint64_t>(1, byte_unit)),
      cpu_us_unit_(std::max<uint64_t>(1, cpu_us_unit)),
      event_unit_(std::max<uint64_t>(1, event_unit)) {}

void TenantCreditScheduler::register_tenant(const std::string& tenant, uint32_t weight, uint64_t cap) {
	if (tenant.empty())
		return;
	auto [it, inserted] = tenants_.try_emplace(tenant);
	it->second.weight = std::max<uint32_t>(1, weight);
	it->second.cap = std::max<uint64_t>(1, cap);
	if (inserted)
		rotation_.push_back(tenant);
}

void TenantCreditScheduler::replenish_round() {
	for (const auto& name : rotation_) {
		auto& t = tenants_[name];
		const uint64_t add = t.weight > std::numeric_limits<uint64_t>::max() / quantum_
		                             ? std::numeric_limits<uint64_t>::max()
		                             : static_cast<uint64_t>(t.weight) * quantum_;
		if (t.debt >= add) {
			t.debt -= add;
		} else {
			const uint64_t net = add - t.debt;
			t.debt = 0;
			const uint64_t sum = net > std::numeric_limits<uint64_t>::max() - t.credit
			                             ? std::numeric_limits<uint64_t>::max()
			                             : t.credit + net;
			t.credit = std::min(t.cap, sum);
		}
	}
	if (rotation_.size() > 1) {
		auto front = std::move(rotation_.front());
		rotation_.pop_front();
		rotation_.push_back(std::move(front));
	}
}

uint64_t TenantCreditScheduler::compute_cost(uint64_t read_bytes, uint64_t predicted_cpu_us,
                                             uint64_t decoded_events) const noexcept {
	return std::max({uint64_t{1}, ceil_div(read_bytes, byte_unit_), ceil_div(predicted_cpu_us, cpu_us_unit_),
	                 ceil_div(decoded_events, event_unit_)});
}

std::optional<uint64_t> TenantCreditScheduler::try_admit(const std::string& tenant, uint64_t read_bytes,
                                                         uint64_t predicted_cpu_us, uint64_t decoded_events) {
	const auto it = tenants_.find(tenant);
	if (it == tenants_.end())
		return std::nullopt;
	const uint64_t cost = compute_cost(read_bytes, predicted_cpu_us, decoded_events);
	if (cost > it->second.cap || cost > it->second.credit)
		return std::nullopt;
	it->second.credit -= cost;
	return cost;
}

void TenantCreditScheduler::reconcile(const std::string& tenant, uint64_t reserved_cost, uint64_t actual_bytes,
                                      uint64_t actual_cpu_us, uint64_t actual_events) {
	const auto it = tenants_.find(tenant);
	if (it == tenants_.end())
		return;
	const uint64_t actual = compute_cost(actual_bytes, actual_cpu_us, actual_events);
	if (actual > reserved_cost) {
		const uint64_t overrun = actual - reserved_cost;
		if (it->second.credit >= overrun) {
			it->second.credit -= overrun;
		} else {
			const uint64_t extra_debt = overrun - it->second.credit;
			it->second.debt = extra_debt > std::numeric_limits<uint64_t>::max() - it->second.debt
			                          ? std::numeric_limits<uint64_t>::max()
			                          : it->second.debt + extra_debt;
			it->second.credit = 0;
		}
	} else if (reserved_cost > actual) {
		const uint64_t refund = reserved_cost - actual;
		const uint64_t sum = refund > std::numeric_limits<uint64_t>::max() - it->second.credit
		                             ? std::numeric_limits<uint64_t>::max()
		                             : it->second.credit + refund;
		it->second.credit = std::min(it->second.cap, sum);
	}
}

uint64_t TenantCreditScheduler::available_credit(const std::string& tenant) const {
	const auto it = tenants_.find(tenant);
	return it == tenants_.end() ? 0 : it->second.credit;
}

}  // namespace etrace::causality
