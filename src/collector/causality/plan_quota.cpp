#include "collector/causality/plan_quota.h"
#include <algorithm>
#include <charconv>
#include <map>
#include <nlohmann/json.hpp>
#include "analysis/probe_plan.h"
#include "coordinator/grant_store.h"
#include "graph_worker/k8s_lease.h"
#include "platform/digest.h"
#include "platform/error.h"

namespace etrace::collector {
namespace {
using Json = nlohmann::json;
constexpr int64_t kMaxLease = 300000000000;
constexpr int64_t kExpiryMargin = 2000000000;
constexpr size_t kHistory = 512;
constexpr auto kLedger = "etrace.io/plan-budget";
}  // namespace
PlanQuota::PlanQuota(uint32_t limit, causality::LeaseHttpClient* client, std::string ns)
    : limit_(limit), client_(client), ns_(std::move(ns)) {
	if (!limit || limit > 256 ||
	    (client &&
	     (ns_.empty() || ns_.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789-") != std::string::npos)))
		throw Error("invalid plan quota configuration");
}

void PlanQuota::attach_storm_grants(coordinator::FencedGrantStore* grants, std::string cluster_uid,
                                    RackResolver rack_resolver) {
	std::lock_guard lock(storm_mu_);
	storm_grants_ = grants;
	cluster_uid_ = cluster_uid.empty() ? "default" : std::move(cluster_uid);
	rack_resolver_ = std::move(rack_resolver);
	storm_bindings_.clear();
}

bool PlanQuota::schedule(causality::v1::PlanAssignment& assignment, const std::vector<std::string>& eligible,
                         uint32_t hosts, int64_t now_ns) {
	if (!hosts || eligible.empty() || now_ns <= 0 || assignment.expires_ns() <= now_ns)
		return false;
	const auto pos = std::ranges::find(eligible, assignment.plan().host());
	if (pos == eligible.end())
		return false;
	const size_t cap = std::min(4u, 1u + (hosts - 1) / 20);
	if (eligible.size() <= cap)
		return true;
	const int64_t start = assignment.issued_ns();
	if (start <= 0 || start > now_ns)
		return false;
	const auto span = assignment.expires_ns() - start;
	const size_t groups = 1 + (eligible.size() - 1) / cap;
	const auto rounds = std::min<size_t>(groups, std::max<int64_t>(1, span / 8000000000LL));
	const auto group = static_cast<size_t>(pos - eligible.begin()) / cap;
	const auto revision = assignment.revision() ? assignment.revision() - 1 : 0;
	const auto offset = ((revision % groups + assignment.round() % groups) * rounds) % groups;
	const auto index = (group + groups - offset) % groups;
	if (index >= rounds)
		return false;
	const int64_t interval = span / static_cast<int64_t>(rounds);
	const auto begin = start + interval * static_cast<int64_t>(index);
	if (index + 1 < rounds)
		assignment.set_expires_ns(begin + interval - kExpiryMargin);
	return begin <= now_ns && now_ns < assignment.expires_ns();
}

uint64_t PlanQuota::apply(Budget& b, Slot& slot, uint32_t hosts, int64_t now_ns) const {
	std::erase_if(b.slots, [&](const auto& item) { return item.deadline <= now_ns - kExpiryMargin; });
	uint32_t active = 0;
	for (auto& entry : b.slots) {
		if (entry.host == slot.host) {
			if (entry.job != slot.job)
				return 0;
			if (slot.revoked) {
				if (slot.id != causality::fenced_plan_id(entry.id, 2 * entry.fence))
					return 0;
				entry.revoked = true;
				return entry.fence;
			}
			if (entry.revoked || entry.id != slot.id || entry.deadline != slot.deadline)
				return 0;
			slot.started = entry.started;
			return entry.fence;
		}
		if (entry.job == slot.job)
			++active;
	}
	if (slot.revoked || b.slots.size() >= limit_ || active >= std::min(4u, 1u + (hosts - 1) / 20) ||
	    b.next >= (UINT64_MAX >> 1) - 1)
		return 0;
	b.next = std::max(b.next, static_cast<uint64_t>(now_ns));
	slot.fence = ++b.next;
	slot.started = now_ns;
	if (b.history.size() >= kHistory)
		b.history.erase(b.history.begin());
	b.history.push_back({slot.job, slot.host, slot.started});
	b.slots.push_back(slot);
	return slot.fence;
}

uint64_t PlanQuota::reserve_with_storm_gate(std::string_view tenant, std::string_view job, std::string_view host,
                                            Slot& slot, uint32_t hosts, int64_t now_ns,
                                            causality::v1::PlanAssignment* plan,
                                            const std::vector<std::string>& eligible) {
	coordinator::FencedGrantStore* store = nullptr;
	std::string cluster_uid;
	RackResolver resolver;
	const StormKey key{sha256_hex(tenant), slot.job, slot.host};
	bool already_bound_same_plan = false;
	{
		std::lock_guard lock(storm_mu_);
		store = storm_grants_;
		if (store) {
			std::erase_if(storm_bindings_,
			              [&](const auto& item) { return item.second.deadline <= now_ns - kExpiryMargin; });
			cluster_uid = cluster_uid_;
			resolver = rack_resolver_;
			const auto it = storm_bindings_.find(key);
			if (it != storm_bindings_.end() && it->second.plan_hash == slot.id) {
				already_bound_same_plan = true;
			}
		}
	}
	if (!store) {
		return transact(tenant, slot, hosts, now_ns, plan, eligible);
	}

	causality::StormCandidate candidate;
	candidate.request_id = slot.id;
	candidate.tenant = std::string(tenant);
	candidate.cluster_uid = std::move(cluster_uid);
	candidate.rack_id = resolver ? resolver(host) : "unknown_rack";
	if (candidate.rack_id.empty()) {
		candidate.rack_id = "unknown_rack";
	}
	candidate.job_attempt = std::string(job);
	candidate.host_id = std::string(host);
	candidate.cause_family = (plan && !plan->plan().covered_gaps().empty()) ? plan->plan().covered_gaps(0) : "plan";
	candidate.requested_ttl_ns = slot.deadline - now_ns;
	if (plan && plan->has_plan()) {
		const auto& p = plan->plan();
		candidate.resources.events_per_second = p.estimated_events_per_second();
		if (p.has_incremental_cost()) {
			const auto& c = p.incremental_cost();
			candidate.resources.cpu_millicores =
			        static_cast<uint32_t>((c.user_cpu_ppm() + c.bpf_cpu_ppm()) / 1000);
			candidate.resources.memory_bytes = c.rss_bytes() + c.map_bytes();
			candidate.resources.bytes_per_second = c.export_bytes_per_second();
		}
	}

	const auto receipt = store->request_grant(candidate, now_ns);
	if (!receipt) {
		return 0;
	}
	const auto token = transact(tenant, slot, hosts, now_ns, plan, eligible);
	if (!token) {
		if (!already_bound_same_plan) {
			store->revoke(receipt->grant_id, now_ns);
			store->confirm_withdrawn(receipt->grant_id, receipt->fence, now_ns);
		}
		return 0;
	}
	{
		std::lock_guard lock(storm_mu_);
		storm_bindings_[key] = StormBinding{
		        .plan_hash = slot.id,
		        .grant_id = receipt->grant_id,
		        .fence = receipt->fence,
		        .deadline = slot.deadline,
		};
	}
	return token;
}

uint64_t PlanQuota::reserve(std::string_view tenant, std::string_view job, std::string_view host, std::string_view id,
                            uint32_t hosts, int64_t now_ns, int64_t deadline_ns, int64_t* started) {
	if (!hosts || now_ns >= INT64_MAX - 1 || tenant.empty() || job.empty() || host.empty() || id.empty() ||
	    now_ns <= 0 || deadline_ns <= now_ns || deadline_ns - now_ns > kMaxLease)
		return 0;
	Slot slot{sha256_hex(job), sha256_hex(host), sha256_hex(id), deadline_ns, 0};
	const auto fence = reserve_with_storm_gate(tenant, job, host, slot, hosts, now_ns, nullptr, {});
	if (started)
		*started = slot.started;
	return fence;
}
uint64_t PlanQuota::reserve_plan(std::string_view tenant, std::string_view job, std::string_view id,
                                 causality::v1::PlanAssignment& plan, const std::vector<std::string>& eligible,
                                 uint32_t hosts, int64_t now_ns, int64_t& started) {
	if (!hosts || eligible.empty() || eligible.size() > causality::kMaxProbeHosts || tenant.empty() ||
	    job.empty() || plan.plan().host().empty() || id.empty() || now_ns <= 0 || plan.issued_ns() <= 0 ||
	    plan.issued_ns() > now_ns || plan.expires_ns() <= now_ns ||
	    plan.expires_ns() - plan.issued_ns() > kMaxLease)
		return 0;
	const std::string host = plan.plan().host();
	Slot slot{sha256_hex(job), sha256_hex(host), sha256_hex(id), plan.expires_ns(), 0};
	auto token = reserve_with_storm_gate(tenant, job, host, slot, hosts, now_ns, &plan, eligible);
	if (token)
		started = slot.started;
	return token;
}

uint64_t PlanQuota::revoke(std::string_view tenant, std::string_view job, std::string_view host,
                           std::string_view capture_ref, int64_t now_ns) {
	if (capture_ref.size() != 64 || tenant.empty() || job.empty() || host.empty() || now_ns <= 0)
		return 0;
	Slot slot{sha256_hex(job), sha256_hex(host), std::string(capture_ref), 0, 0, 0, true};
	auto fence = transact(tenant, slot, 0, now_ns);
	if (!fence) {
		return 0;
	}
	coordinator::FencedGrantStore* store = nullptr;
	std::string grant_id;
	{
		std::lock_guard lock(storm_mu_);
		store = storm_grants_;
		if (store) {
			const auto it = storm_bindings_.find({sha256_hex(tenant), slot.job, slot.host});
			if (it != storm_bindings_.end()) {
				grant_id = it->second.grant_id;
			}
		}
	}
	if (store && !grant_id.empty()) {
		store->revoke(grant_id, now_ns);
	}
	return 2 * fence + 1;
}

bool PlanQuota::confirm_withdrawn(std::string_view tenant, std::string_view job, std::string_view host,
                                  int64_t now_ns) {
	if (tenant.empty() || job.empty() || host.empty() || now_ns <= 0) {
		return false;
	}
	coordinator::FencedGrantStore* store = nullptr;
	StormBinding binding;
	{
		std::lock_guard lock(storm_mu_);
		store = storm_grants_;
		if (!store) {
			return false;
		}
		const auto it = storm_bindings_.find({sha256_hex(tenant), sha256_hex(job), sha256_hex(host)});
		if (it == storm_bindings_.end()) {
			return false;
		}
		binding = std::move(it->second);
		storm_bindings_.erase(it);
	}
	return store->confirm_withdrawn(binding.grant_id, binding.fence, now_ns);
}
uint64_t PlanQuota::transact(std::string_view tenant, Slot& slot, uint32_t hosts, int64_t now_ns,
                             causality::v1::PlanAssignment* plan, const std::vector<std::string>& eligible) {
	auto grant = [&](Budget& state) -> uint64_t {
		if (plan) {
			std::map<std::string, int64_t> last;
			for (const auto& prior : state.history)
				if (prior.job == slot.job && prior.started < plan->issued_ns())
					last[prior.host] = std::max(last[prior.host], prior.started);
			auto order = eligible;
			if (hosts > 64 && order.size() > 4 && !plan->diagnosis_id().empty()) {
				// Keep the three role priorities and rotate one cold admission across all other hosts.
				const auto digest = sha256_hex(plan->diagnosis_id());
				uint64_t offset = 0;
				std::from_chars(digest.data(), digest.data() + 16, offset, 16);
				auto first = order.begin() + 3;
				std::rotate(first, first + offset % (order.size() - 3), order.end());
			}
			if (!last.empty()) {
				std::map<std::string, int64_t> ages;
				std::string_view cursor;
				for (auto it = state.history.rbegin(); it != state.history.rend(); ++it)
					if (it->job == slot.job && it->started < plan->issued_ns()) {
						cursor = it->host;
						break;
					}
				std::string previous;
				for (const auto& name : order) {
					const auto id = sha256_hex(name);
					ages[name] = last[id];
					if (id == cursor)
						previous = name;
				}
				if (order.size() > kHistory && !previous.empty()) {
					std::ranges::sort(order);
					std::rotate(order.begin(), std::ranges::upper_bound(order, previous),
					            order.end());
				}
				std::ranges::stable_sort(order, {}, [&](const auto& name) { return ages.at(name); });
			}
			auto window = *plan;
			if (!last.empty()) {
				window.set_revision(1);
				window.set_round(0);
			}
			if (!schedule(window, order, hosts, now_ns))
				return 0;
			slot.deadline = window.expires_ns();
			plan->set_expires_ns(slot.deadline);
		}
		return apply(state, slot, hosts, now_ns);
	};
	if (!client_) {
		std::lock_guard lock(mutex_);
		return grant(local_);
	}
	auto name = "etrace-budget-" + sha256_hex(tenant).substr(0, 40);
	auto path = "/apis/coordination.k8s.io/v1/namespaces/" + ns_ + "/leases";
	auto url = path + "/" + name;
	auto result = client_->get(url);
	Budget budget;
	Json lease;
	if (result.status == 404) {
		if (slot.revoked)
			return 0;
		lease = {{"apiVersion", "coordination.k8s.io/v1"},
		         {"kind", "Lease"},
		         {"metadata", {{"name", name}, {"namespace", ns_}}},
		         {"spec", Json::object()}};
	} else if (result.status == 200) {
		lease = Json::parse(result.body);
		auto& metadata = lease.at("metadata");
		if (metadata.at("resourceVersion").get<std::string>().empty() || metadata.contains("deletionTimestamp"))
			return 0;
		auto stored = Json::parse(metadata.at("annotations").at(kLedger).get<std::string>());
		if (stored.at("limit") != limit_ || !stored.at("slots").is_array() ||
		    stored.at("slots").size() > limit_)
			return 0;
		budget.next = stored.at("fence").get<uint64_t>();
		if (stored.contains("history")) {
			const auto& rows = stored.at("history");
			if (!rows.is_array() || rows.size() > kHistory)
				return 0;
			for (const auto& row : rows) {
				if (!row.is_array() || row.size() != 3)
					return 0;
				auto& prior = budget.history.emplace_back(row.at(0).get<std::string>(),
				                                          row.at(1).get<std::string>(),
				                                          row.at(2).get<int64_t>());
				if (prior.job.size() != 64 || prior.host.size() != 64 || prior.started <= 0)
					return 0;
			}
		}
		for (const auto& row : stored.at("slots")) {
			Slot entry{row.at(0).get<std::string>(), row.at(1).get<std::string>(),
			           row.at(2).get<std::string>(), row.at(3).get<int64_t>(), row.at(4).get<uint64_t>()};
			if (row.size() != 5 && row.size() != 7)
				return 0;
			if (row.size() == 7) {
				entry.started = row.at(5).get<int64_t>();
				entry.revoked = row.at(6).get<bool>();
			}
			if (entry.fence >= (UINT64_MAX >> 1) || !entry.fence || entry.fence > budget.next ||
			    entry.deadline <= 0 || entry.job.size() != 64 || entry.host.size() != 64 ||
			    entry.id.size() != 64)
				return 0;
			budget.slots.push_back(std::move(entry));
		}
	} else
		return 0;
	const auto previous = budget.next;
	const auto token = grant(budget);
	if (!token || (!slot.revoked && token <= previous))
		return token;
	Json rows = Json::array();
	for (const auto& entry : budget.slots)
		rows.push_back(
		        {entry.job, entry.host, entry.id, entry.deadline, entry.fence, entry.started, entry.revoked});
	Json history = Json::array();
	for (const auto& entry : budget.history)
		history.push_back({entry.job, entry.host, entry.started});
	lease["metadata"]["annotations"][kLedger] = Json{
	        {"limit", limit_},
	        {"fence", budget.next},
	        {"slots", std::move(rows)},
	        {"history", std::move(history)}}.dump();
	const auto write = result.status == 404 ? client_->post(path, lease.dump()) : client_->put(url, lease.dump());
	return write.status == 200 || write.status == 201 ? token : 0;
}
}  // namespace etrace::collector
