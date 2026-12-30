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
	std::string root;
	bool valid() const;
	bool can_follow(const Publication& previous) const;
	bool operator==(const Publication&) const = default;
};

struct Lease {
	std::string partition_key;
	std::string holder_id;
	uint64_t fencing_token = 0;
	std::chrono::steady_clock::time_point expires_at{};
	Publication committed;
	std::string resource_uid;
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
	virtual void settled(const Lease&) {}
	virtual Publication lookup(std::string_view) const;
};

// In-process single-writer coordinator used when running a standalone worker.
class LocalLeaseCoordinator final : public LeaseCoordinator {
public:
	std::optional<Lease> acquire(std::string_view partition_key, std::string_view holder_id, Duration ttl) override;
	bool renew(const Lease& lease, Duration ttl) override;
	bool valid(const Lease& lease) const override;
	void release(const Lease& lease) override;
	bool commit(const Lease& lease, const Publication& next) override;
	void settled(const Lease& lease) override;
	Publication lookup(std::string_view key) const override;

private:
	mutable std::mutex mu_;
	uint64_t next_token_ = 0;
	std::unordered_map<std::string, Lease> leases_;
};

}  // namespace etrace::causality
