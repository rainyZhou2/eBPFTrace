#include "collector/causality/plan_quota.h"
#include <algorithm>
#include <nlohmann/json.hpp>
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

uint64_t PlanQuota::apply(Budget& b, Slot& slot, uint32_t hosts, int64_t now_ns) const {
	std::erase_if(b.slots, [&](const auto& item) { return item.deadline <= now_ns - kExpiryMargin; });
	uint32_t active = 0;
	for (const auto& entry : b.slots) {
		if (entry.host == slot.host)
			return entry.job == slot.job && entry.id == slot.id && entry.deadline == slot.deadline
			               ? entry.fence
			               : 0;
		if (entry.job == slot.job)
			++active;
	}
	if (b.slots.size() >= limit_ || active >= std::min(4u, 1u + (hosts - 1) / 20) || b.next == UINT64_MAX)
		return 0;
	slot.fence = ++b.next;
	b.slots.push_back(slot);
	return slot.fence;
}

uint64_t PlanQuota::reserve(std::string_view tenant, std::string_view job, std::string_view host, std::string_view id,
                            uint32_t hosts, int64_t now_ns, int64_t deadline_ns) {
	if (!hosts || tenant.empty() || job.empty() || host.empty() || id.empty() || now_ns <= 0 ||
	    deadline_ns <= now_ns || deadline_ns - now_ns > kMaxLease)
		return 0;
	Slot slot{sha256_hex(job), sha256_hex(host), sha256_hex(id), deadline_ns, 0};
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
			if (!entry.fence || entry.fence > budget.next || entry.deadline <= 0 ||
			    entry.job.size() != 64 || entry.host.size() != 64 || entry.id.size() != 64)
				return 0;
			budget.slots.push_back(std::move(entry));
		}
	} else
		return 0;
	const auto previous = budget.next;
	const auto token = apply(budget, slot, hosts, now_ns);
	if (!token || token <= previous)
		return token;
	Json rows = Json::array();
	for (const auto& entry : budget.slots)
		rows.push_back({entry.job, entry.host, entry.id, entry.deadline, entry.fence});
	lease["metadata"]["annotations"][kLedger] =
	        Json{{"limit", limit_}, {"fence", budget.next}, {"slots", std::move(rows)}}.dump();
	const auto write = result.status == 404 ? client_->post(path, lease.dump()) : client_->put(url, lease.dump());
	return write.status == 200 || write.status == 201 ? token : 0;
}
}  // namespace etrace::collector
