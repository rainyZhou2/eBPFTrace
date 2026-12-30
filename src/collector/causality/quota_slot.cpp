#include "collector/causality/quota_slot.h"

#include <algorithm>
#include <format>
#include <nlohmann/json.hpp>
#include "platform/digest.h"
#include "platform/error.h"
#include "platform/hex.h"
#include "platform/json_record.h"

namespace etrace::collector {
namespace {
using Json = nlohmann::json;
constexpr auto annotation = "etrace.io/fact-slots";
constexpr auto lifetime = 20s;
}  // namespace

FactQuota local_quota(FactQuota total, uint32_t slots) {
	total.validate();
	if (!slots)
		return total;
	if (slots > 32)
		throw Error("too many fact quota slots");
	auto divide = [&](uint64_t value) {
		if (value && value < slots)
			throw Error("fact quota below slot count");
		return value / slots;
	};
	FactQuota local{divide(total.bytes_per_second), divide(total.burst_bytes), divide(total.events_per_second),
	                divide(total.burst_events)};
	local.validate();
	if ((local.bytes_per_second && local.burst_bytes > local.bytes_per_second * lifetime.count()) ||
	    (local.events_per_second && local.burst_events > local.events_per_second * lifetime.count()))
		throw Error("fact burst exceeds slot recovery interval");
	return local;
}

std::string quota_scope(const FactQuota& tenant, const FactQuota& job) {
	auto encode = [](const FactQuota& quota) {
		return std::format("{}/{}/{}/{}", quota.bytes_per_second, quota.burst_bytes, quota.events_per_second,
		                   quota.burst_events);
	};
	return sha256_hex(encode(tenant) + "/" + encode(job));
}

QuotaSlot::QuotaSlot(causality::LeaseHttpClient& client, std::string_view ns, std::string_view tenant, uint32_t slots,
                     std::string scope)
    : client_(client),
      path_(std::format("/apis/coordination.k8s.io/v1/namespaces/{}/leases/etrace-budget-{}", ns,
                        sha256_hex(tenant).substr(0, 40))),
      scope_(std::move(scope)),
      owner_(random_hex(16)) {
	if (!slots || slots > 32 || tenant.empty() || ns.empty() || scope_.empty())
		throw Error("invalid quota slot configuration");
	observed_.resize(slots);
}

bool QuotaSlot::valid(Time now) const {
	return now < until_.load();
}

bool QuotaSlot::refresh(Time start) {
	auto response = client_.get(path_);
	if (response.status != 200 || response.body.size() > 1u << 20)
		return false;
	auto lease = Json::parse(response.body);
	auto& meta = lease.at("metadata");
	const auto uid = meta.at("uid").get<std::string>();
	if (uid.empty() || meta.at("resourceVersion").get<std::string>().empty() || meta.contains("deletionTimestamp"))
		return false;
	auto& annotations = meta.at("annotations");
	if (!annotations.contains("etrace.io/plan-budget"))
		return false;
	std::vector<std::string> slots(observed_.size());
	if (annotations.contains(annotation)) {
		auto record = parse_flat_record(annotations.at(annotation).get<std::string>());
		if (!record.is_object() || record.value("scope", "") != scope_ || !record.contains("slots") ||
		    !record["slots"].is_array() || record["slots"].size() != slots.size())
			return false;
		slots = record["slots"].get<std::vector<std::string>>();
	}
	const auto observed = std::max(start, std::chrono::steady_clock::now());
	size_t selected = slots.size();
	for (size_t i = 0; i < slots.size(); ++i) {
		const auto& token = slots[i];
		if (!token.empty() && !is_lower_hex(token, 64))
			return false;
		auto& previous = observed_[i];
		const auto stamp = uid + "/" + token;
		if (previous.stamp != stamp)
			previous = {stamp, observed};
		// A contender must observe the same pulse for a full grant lifetime on its own monotonic clock.
		if (token.starts_with(owner_))
			selected = i;
		else if (selected == slots.size() && (token.empty() || observed - previous.seen >= lifetime + 1s))
			selected = i;
	}
	if (selected == slots.size() || observed >= start + lifetime)
		return false;
	slots[selected] = owner_ + random_hex(16);
	const auto value = Json{{"scope", scope_}, {"slots", slots}}.dump();
	annotations[annotation] = value;
	const auto written = client_.put(path_, lease.dump());
	if (written.status != 200 || written.body.size() > 1u << 20)
		return false;
	auto result = Json::parse(written.body);
	auto& confirmed = result.at("metadata");
	if (confirmed.at("uid") != uid || confirmed.contains("deletionTimestamp") ||
	    confirmed.at("resourceVersion") == meta.at("resourceVersion") ||
	    confirmed.at("annotations").at(annotation) != value)
		return false;
	until_.store(start + lifetime);
	return valid(std::chrono::steady_clock::now());
}
}  // namespace etrace::collector
