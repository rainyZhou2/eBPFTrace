#pragma once

#include <chrono>
#include <cstdint>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>

#include "platform/time.h"

namespace etrace::causality {

struct Publication {
	uint64_t revision = 0;
	int64_t cutoff = 0;
	std::string digest;
};

struct Lease {
	std::string partition_key;
	std::string holder_id;
	uint64_t fencing_token = 0;
	std::chrono::steady_clock::time_point expires_at{};
	Publication committed;
};

// Coordination port for partition ownership; implementations backed by
// Kubernetes Lease or etcd/CAS stores ensure ClickHouse is not used as a lock.
class LeaseCoordinator {
public:
	virtual ~LeaseCoordinator() = default;
	virtual std::optional<Lease> acquire(std::string_view partition_key, std::string_view holder_id,
	                                     Duration ttl) = 0;
	virtual bool renew(const Lease& lease, Duration ttl) = 0;
	virtual bool valid(const Lease& lease) const = 0;
	virtual void release(const Lease& lease) = 0;
	virtual bool commit(const Lease& lease, const Publication&) { return valid(lease); }
};

// In-process single-writer coordinator used when running a standalone worker.
class LocalLeaseCoordinator final : public LeaseCoordinator {
public:
	std::optional<Lease> acquire(std::string_view partition_key, std::string_view holder_id,
	                             Duration ttl) override {
		std::lock_guard lock(mu_);
		if (ttl <= 0s || holder_id.empty())
			return std::nullopt;
		const auto now = std::chrono::steady_clock::now();
		auto& slot = leases_[std::string(partition_key)];
		if (!slot.holder_id.empty() && slot.expires_at > now) {
			return std::nullopt;
		}
		if (slot.holder_id != holder_id || slot.expires_at <= now) {
			slot.fencing_token = ++next_token_;
		}
		slot.partition_key = std::string(partition_key);
		slot.holder_id = std::string(holder_id);
		slot.expires_at = now + ttl;
		return slot;
	}

	bool renew(const Lease& lease, Duration ttl) override {
		std::lock_guard lock(mu_);
		auto it = leases_.find(lease.partition_key);
		if (it == leases_.end() || it->second.expires_at <= std::chrono::steady_clock::now() ||
		    it->second.holder_id != lease.holder_id || it->second.fencing_token != lease.fencing_token) {
			return false;
		}
		it->second.expires_at = std::chrono::steady_clock::now() + ttl;
		return true;
	}

	bool valid(const Lease& lease) const override {
		std::lock_guard lock(mu_);
		auto it = leases_.find(lease.partition_key);
		if (it == leases_.end()) {
			return false;
		}
		return it->second.holder_id == lease.holder_id && it->second.fencing_token == lease.fencing_token &&
		       it->second.expires_at > std::chrono::steady_clock::now();
	}

	void release(const Lease& lease) override {
		std::lock_guard lock(mu_);
		auto it = leases_.find(lease.partition_key);
		if (it != leases_.end() && it->second.holder_id == lease.holder_id &&
		    it->second.fencing_token == lease.fencing_token) {
			leases_.erase(it);
		}
	}

private:
	mutable std::mutex mu_;
	uint64_t next_token_ = 0;
	std::unordered_map<std::string, Lease> leases_;
};

}  // namespace etrace::causality
