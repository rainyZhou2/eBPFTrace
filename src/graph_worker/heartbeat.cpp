#include "graph_worker/heartbeat.h"

#include "platform/error.h"
#include "platform/sync.h"

namespace etrace::causality {

LeaseHeartbeat::LeaseHeartbeat(LeaseCoordinator& coordinator, Lease lease, Duration ttl, const log::Logger& log)
    : coordinator_(coordinator), lease_(std::move(lease)), ttl_(ttl), log_(log), worker_([this](std::stop_token st) {
	      run(st);
      }) {}
LeaseHeartbeat::~LeaseHeartbeat() {
	if (worker_.joinable()) {
		worker_.request_stop();
		worker_.join();
	}
	try {
		coordinator_.release(lease_);
	} catch (const std::exception& e) {
		log_.warn("worker lease release failed", {{"err", e}});
	}
}
bool LeaseHeartbeat::renew() {
	const auto tick = std::chrono::steady_clock::now();
	if (tick >= lease_.expires_at || !coordinator_.renew(lease_, ttl_))
		return false;
	// Conservatively count the RPC latency against the granted interval.
	lease_.expires_at = tick + ttl_;
	return std::chrono::steady_clock::now() < lease_.expires_at;
}
void LeaseHeartbeat::run(std::stop_token stop) {
	try {
		while (sleep_for(stop, std::max(Duration(1ms), ttl_ / 3))) {
			if (!renew()) {
				lost_.request_stop();
				return;
			}
		}
	} catch (const std::exception& e) {
		lost_.request_stop();
		log_.warn("lease renewal failed", {{"err", e}});
	} catch (...) {
		lost_.request_stop();
		log_.error("unexpected lease renewal failure");
	}
}
bool LeaseHeartbeat::finish() {
	if (worker_.joinable()) {
		worker_.request_stop();
		worker_.join();
		if (!lost_.stop_requested()) {
			try {
				if (!renew())
					lost_.request_stop();
			} catch (...) {
				lost_.request_stop();
				throw;
			}
		}
	}
	return !lost_.stop_requested() && std::chrono::steady_clock::now() < lease_.expires_at;
}
const Lease& LeaseHeartbeat::lease() const {
	if (worker_.joinable())
		throw Error("lease renewal is still active");
	return lease_;
}
}  // namespace etrace::causality
