#pragma once

#include <cstdint>
#include <deque>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <tuple>

#include "core/causality/admission_plan.h"

namespace etrace::coordinator {

struct GrantReceipt {
	std::string allocation_epoch;
	std::string grant_id;
	uint64_t fence = 0;
	uint64_t binding_generation = 0;
	int64_t issued_ns = 0;
	int64_t not_after_ns = 0;
	int64_t max_ttl_ns = 0;
	causality::ResourceVector resource_vector{};
};

class FencedGrantStore {
public:
	FencedGrantStore(std::string allocation_epoch, causality::HierarchicalLimits limits,
	                 int64_t max_ttl_ns = 20000000000LL, int64_t clock_skew_guard_ns = 1000000000LL);

	std::optional<GrantReceipt> request_grant(const causality::StormCandidate& request, int64_t now_ns,
	                                          std::string_view expected_epoch = {});

	bool revoke(std::string_view grant_id, int64_t now_ns);
	bool confirm_withdrawn(std::string_view grant_id, uint64_t fence, int64_t now_ns);
	void rotate_epoch(std::string new_epoch);

private:
	using IdempotencyKey = std::tuple<std::string, std::string, std::string, std::string, std::string>;

	struct ActiveRecord {
		IdempotencyKey idem_key;
		causality::StormCandidate candidate;
		GrantReceipt receipt;
		bool revoked = false;
		bool withdrawn_confirmed = false;
	};

	bool slot_occupied(const ActiveRecord& rec, int64_t now_ns) const noexcept;
	void prune_expired_locked(int64_t now_ns);
	causality::DomainOccupancy current_occupancy_locked(int64_t now_ns) const;

	mutable std::mutex mu_;
	std::string epoch_;
	causality::HierarchicalLimits limits_;
	int64_t max_ttl_ns_;
	int64_t clock_skew_guard_ns_;
	uint64_t next_fence_ = 0;
	std::map<std::string, ActiveRecord> by_grant_id_;
	std::map<IdempotencyKey, std::string> by_idempotency_key_;
	std::set<std::string> retired_epochs_;
	std::deque<std::string> retired_fifo_;
};

}  // namespace etrace::coordinator
