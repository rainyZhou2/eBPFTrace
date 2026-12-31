#include "coordinator/grant_store.h"

#include <algorithm>
#include <format>
#include <limits>

namespace etrace::coordinator {
namespace {

int64_t saturating_add_i64(int64_t a, int64_t b) noexcept {
	if (b > 0 && a > std::numeric_limits<int64_t>::max() - b)
		return std::numeric_limits<int64_t>::max();
	if (b < 0 && a < std::numeric_limits<int64_t>::min() - b)
		return std::numeric_limits<int64_t>::min();
	return a + b;
}

}  // namespace

FencedGrantStore::FencedGrantStore(std::string allocation_epoch, causality::HierarchicalLimits limits,
                                   int64_t max_ttl_ns, int64_t clock_skew_guard_ns)
    : epoch_(std::move(allocation_epoch)),
      limits_(limits),
      max_ttl_ns_(std::max<int64_t>(1, max_ttl_ns)),
      clock_skew_guard_ns_(std::max<int64_t>(0, clock_skew_guard_ns)) {}

bool FencedGrantStore::slot_occupied(const ActiveRecord& rec, int64_t now_ns) const noexcept {
	if (rec.withdrawn_confirmed)
		return false;
	return now_ns < saturating_add_i64(rec.receipt.not_after_ns, clock_skew_guard_ns_);
}

void FencedGrantStore::prune_expired_locked(int64_t now_ns) {
	for (auto it = by_grant_id_.begin(); it != by_grant_id_.end();) {
		const auto& rec = it->second;
		if (!slot_occupied(rec, now_ns) && (rec.revoked || now_ns >= rec.receipt.not_after_ns)) {
			by_idempotency_key_.erase(rec.idem_key);
			it = by_grant_id_.erase(it);
		} else {
			++it;
		}
	}
}

causality::DomainOccupancy FencedGrantStore::current_occupancy_locked(int64_t now_ns) const {
	causality::DomainOccupancy occ;
	for (const auto& [_, rec] : by_grant_id_) {
		if (slot_occupied(rec, now_ns))
			causality::apply_candidate_occupancy(rec.candidate, occ);
	}
	return occ;
}

std::optional<GrantReceipt> FencedGrantStore::request_grant(const causality::StormCandidate& request, int64_t now_ns,
                                                            std::string_view expected_epoch) {
	std::lock_guard lock(mu_);
	if (!expected_epoch.empty() &&
	    (expected_epoch != epoch_ || retired_epochs_.contains(std::string(expected_epoch))))
		return std::nullopt;
	if (request.requested_ttl_ns <= 0)
		return std::nullopt;

	prune_expired_locked(now_ns);

	const IdempotencyKey idem_key{epoch_, request.cluster_uid, request.tenant, request.host_id, request.request_id};
	if (const auto it = by_idempotency_key_.find(idem_key); it != by_idempotency_key_.end()) {
		const auto git = by_grant_id_.find(it->second);
		if (git == by_grant_id_.end() || git->second.revoked || now_ns >= git->second.receipt.not_after_ns)
			return std::nullopt;
		return git->second.receipt;
	}

	const auto occ = current_occupancy_locked(now_ns);
	if (!causality::can_admit_candidate(request, limits_, occ))
		return std::nullopt;

	const uint64_t fence = ++next_fence_;
	const int64_t ttl = std::min(request.requested_ttl_ns, max_ttl_ns_);
	GrantReceipt receipt{
	        .allocation_epoch = epoch_,
	        .grant_id = std::format("grant-{}-{}", epoch_, fence),
	        .fence = fence,
	        .binding_generation = request.binding_generation,
	        .issued_ns = now_ns,
	        .not_after_ns = saturating_add_i64(now_ns, ttl),
	        .max_ttl_ns = max_ttl_ns_,
	        .resource_vector = request.resources,
	};
	by_idempotency_key_.emplace(idem_key, receipt.grant_id);
	by_grant_id_.emplace(receipt.grant_id,
	                     ActiveRecord{.idem_key = idem_key, .candidate = request, .receipt = receipt});
	return receipt;
}

bool FencedGrantStore::revoke(std::string_view grant_id, int64_t now_ns) {
	std::lock_guard lock(mu_);
	const auto it = by_grant_id_.find(std::string(grant_id));
	if (it == by_grant_id_.end())
		return false;
	it->second.revoked = true;
	prune_expired_locked(now_ns);
	return true;
}

bool FencedGrantStore::confirm_withdrawn(std::string_view grant_id, uint64_t fence, int64_t now_ns) {
	std::lock_guard lock(mu_);
	const auto it = by_grant_id_.find(std::string(grant_id));
	if (it == by_grant_id_.end() || it->second.receipt.fence != fence)
		return false;
	it->second.revoked = true;
	it->second.withdrawn_confirmed = true;
	prune_expired_locked(now_ns);
	return true;
}

void FencedGrantStore::rotate_epoch(std::string new_epoch) {
	std::lock_guard lock(mu_);
	if (!epoch_.empty() && epoch_ != new_epoch) {
		if (retired_epochs_.insert(epoch_).second) {
			retired_fifo_.push_back(epoch_);
			while (retired_fifo_.size() > 64) {
				retired_epochs_.erase(retired_fifo_.front());
				retired_fifo_.pop_front();
			}
		}
	}
	epoch_ = std::move(new_epoch);
}

}  // namespace etrace::coordinator
