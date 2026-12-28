#include "collector/causality/plan_quota.h"
#include <algorithm>
#include <nlohmann/json.hpp>
#include "analysis/probe_plan.h"
#include "graph_worker/k8s_lease.h"
#include "platform/digest.h"
#include "platform/error.h"

namespace etrace::collector {
namespace {
using Json = nlohmann::json;
constexpr int64_t kMaxLease = 300000000000;
constexpr int64_t kExpiryMargin = 2000000000;
constexpr auto kLedger = "etrace.io/plan-budget";
}  // namespace
PlanQuota::PlanQuota(uint32_t limit, causality::LeaseHttpClient* client, std::string ns)
    : limit_(limit), client_(client), ns_(std::move(ns)) {
	if (!limit || limit > 256 ||
	    (client &&
	     (ns_.empty() || ns_.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789-") != std::string::npos)))
		throw Error("invalid plan quota configuration");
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
	b.slots.push_back(slot);
	return slot.fence;
}

uint64_t PlanQuota::reserve(std::string_view tenant, std::string_view job, std::string_view host, std::string_view id,
                            uint32_t hosts, int64_t now_ns, int64_t deadline_ns, int64_t* started) {
	if (!hosts || now_ns >= INT64_MAX - 1 || tenant.empty() || job.empty() || host.empty() || id.empty() ||
	    now_ns <= 0 || deadline_ns <= now_ns || deadline_ns - now_ns > kMaxLease)
		return 0;
	Slot slot{sha256_hex(job), sha256_hex(host), sha256_hex(id), deadline_ns, 0};
	const auto fence = transact(tenant, slot, hosts, now_ns);
	if (started)
		*started = slot.started;
	return fence;
}
uint64_t PlanQuota::revoke(std::string_view tenant, std::string_view job, std::string_view host,
                           std::string_view capture_ref, int64_t now_ns) {
	if (capture_ref.size() != 64 || tenant.empty() || job.empty() || host.empty() || now_ns <= 0)
		return 0;
	Slot slot{sha256_hex(job), sha256_hex(host), std::string(capture_ref), 0, 0, 0, true};
	auto fence = transact(tenant, slot, 0, now_ns);
	return fence ? 2 * fence + 1 : 0;
}
uint64_t PlanQuota::transact(std::string_view tenant, Slot& slot, uint32_t hosts, int64_t now_ns) {
	if (!client_) {
		std::lock_guard lock(mutex_);
		return apply(local_, slot, hosts, now_ns);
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
	const auto token = apply(budget, slot, hosts, now_ns);
	if (!token || (!slot.revoked && token <= previous))
		return token;
	Json rows = Json::array();
	for (const auto& entry : budget.slots)
		rows.push_back(
		        {entry.job, entry.host, entry.id, entry.deadline, entry.fence, entry.started, entry.revoked});
	lease["metadata"]["annotations"][kLedger] =
	        Json{{"limit", limit_}, {"fence", budget.next}, {"slots", std::move(rows)}}.dump();
	const auto write = result.status == 404 ? client_->post(path, lease.dump()) : client_->put(url, lease.dump());
	return write.status == 200 || write.status == 201 ? token : 0;
}
}  // namespace etrace::collector
