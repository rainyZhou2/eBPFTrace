#pragma once

#include <thread>
#include "graph_worker/lease.h"
#include "platform/log.h"

namespace etrace::causality {

// Only the renewal thread accesses the lease until finish() joins it.
class LeaseHeartbeat {
public:
	LeaseHeartbeat(LeaseCoordinator&, Lease, Duration, const log::Logger&);
	~LeaseHeartbeat();
	LeaseHeartbeat(const LeaseHeartbeat&) = delete;
	LeaseHeartbeat& operator=(const LeaseHeartbeat&) = delete;
	std::stop_token token() const { return lost_.get_token(); }
	bool finish();
	const Lease& lease() const;

private:
	void run(std::stop_token);
	bool renew();
	LeaseCoordinator& coordinator_;
	Lease lease_;
	Duration ttl_;
	log::Logger log_;
	std::stop_source lost_;
	std::jthread worker_;
};
}  // namespace etrace::causality
