#include "graph_worker/lease.h"
#include "platform/error.h"
#include "platform/hex.h"

namespace etrace::causality {
namespace {
using Clock = std::chrono::steady_clock;
bool owns(const Lease& slot, const Lease& lease) {
	return !slot.holder_id.empty() && slot.holder_id == lease.holder_id &&
	       slot.fencing_token == lease.fencing_token;
}
}  // namespace
Publication LeaseCoordinator::lookup(std::string_view) const {
	throw Error("lease discovery unsupported");
}
Publication LocalLeaseCoordinator::lookup(std::string_view key) const {
	std::lock_guard lock(mu_);
	const auto it = leases_.find(std::string(key));
	return it == leases_.end() ? Publication{} : it->second.committed;
}
bool Publication::valid() const {
	return revision && cutoff > 0 && is_lower_hex(digest, 64) && (root.empty() || is_lower_hex(root, 64));
}
bool Publication::can_follow(const Publication& previous) const {
	return valid() && (!previous.revision || *this == previous ||
	                   (revision - 1 == previous.revision && cutoff >= previous.cutoff));
}

std::optional<Lease> LocalLeaseCoordinator::acquire(std::string_view partition_key, std::string_view holder_id,
                                                    Duration ttl) {
	if (ttl <= 0s || holder_id.empty() || partition_key.empty())
		return {};
	std::lock_guard lock(mu_);
	const auto now = Clock::now();
	const std::string key(partition_key);
	constexpr size_t max_slots = 4096;
	if (leases_.size() >= max_slots && !leases_.contains(key)) {
		// Longer than the maximum configured recovery horizon (20 attempts of 10 minutes).
		std::erase_if(leases_, [&](const auto& entry) { return entry.second.expires_at + 4h < now; });
		if (leases_.size() >= max_slots)
			throw Error("local publication capacity exhausted");
	}
	auto& slot = leases_[key];
	if (!slot.holder_id.empty() && slot.expires_at > now)
		return {};
	slot.partition_key = key;
	slot.holder_id = holder_id;
	slot.expires_at = now + ttl;
	slot.fencing_token = ++next_token_;
	return slot;
}
bool LocalLeaseCoordinator::renew(const Lease& lease, Duration ttl) {
	std::lock_guard lock(mu_);
	auto it = leases_.find(lease.partition_key);
	const auto now = Clock::now();
	if (ttl <= 0s || it == leases_.end() || !owns(it->second, lease) || it->second.expires_at <= now)
		return false;
	it->second.expires_at = now + ttl;
	return true;
}
bool LocalLeaseCoordinator::valid(const Lease& lease) const {
	std::lock_guard lock(mu_);
	auto it = leases_.find(lease.partition_key);
	return it != leases_.end() && owns(it->second, lease) && it->second.expires_at > Clock::now();
}
void LocalLeaseCoordinator::release(const Lease& lease) {
	std::lock_guard lock(mu_);
	auto it = leases_.find(lease.partition_key);
	if (it == leases_.end() || !owns(it->second, lease))
		return;
	if (it->second.committed.revision)
		it->second.holder_id.clear();
	else
		leases_.erase(it);
}
bool LocalLeaseCoordinator::commit(const Lease& lease, const Publication& next) {
	std::lock_guard lock(mu_);
	auto it = leases_.find(lease.partition_key);
	if (it == leases_.end() || !owns(it->second, lease) || it->second.expires_at <= Clock::now() ||
	    !next.can_follow(it->second.committed))
		return false;
	it->second.committed = next;
	return true;
}
void LocalLeaseCoordinator::settled(const Lease& lease) {
	std::lock_guard lock(mu_);
	auto it = leases_.find(lease.partition_key);
	if (it != leases_.end() && owns(it->second, lease) && it->second.expires_at > Clock::now())
		it->second.committed = {};
}
}  // namespace etrace::causality
