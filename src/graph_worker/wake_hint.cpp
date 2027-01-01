#include "graph_worker/wake_hint.h"

#include <algorithm>

namespace etrace::causality {

WakeHintChannel::WakeHintChannel(Duration min_interval, size_t max_tenants)
    : min_interval_(std::max(Duration(0), min_interval)), max_tenants_(std::max<size_t>(1, max_tenants)) {}

bool WakeHintChannel::notify(std::string_view tenant) {
	if (tenant.empty() || tenant.size() > 128) {
		return false;
	}
	const auto now_tp = std::chrono::steady_clock::now();
	bool admitted = false;
	{
		std::lock_guard lock(mu_);
		auto it = tenants_.find(std::string(tenant));
		if (it == tenants_.end()) {
			if (tenants_.size() >= max_tenants_) {
				auto victim = tenants_.end();
				for (auto cur = tenants_.begin(); cur != tenants_.end(); ++cur) {
					if (!cur->second.pending &&
					    (victim == tenants_.end() ||
					     cur->second.last_notified < victim->second.last_notified)) {
						victim = cur;
					}
				}
				if (victim == tenants_.end()) {
					return false;
				}
				tenants_.erase(victim);
			}
			it = tenants_.emplace(std::string(tenant), TenantState{}).first;
		}
		if (it->second.pending) {
			return false;
		}
		if (it->second.initialized && min_interval_ > Duration(0) &&
		    now_tp - it->second.last_notified < min_interval_) {
			return false;
		}
		it->second.initialized = true;
		it->second.last_notified = now_tp;
		it->second.pending = true;
		admitted = true;
	}
	if (admitted) {
		cv_.notify_all();
	}
	return admitted;
}

bool WakeHintChannel::wait_or_sleep(std::stop_token stop, std::string_view tenant, Duration timeout) {
	if (stop.stop_requested()) {
		return false;
	}
	const std::string key(tenant);
	std::unique_lock lock(mu_);
	auto consume_if_pending = [&]() -> bool {
		if (key.empty()) {
			return false;
		}
		const auto it = tenants_.find(key);
		if (it != tenants_.end() && it->second.pending) {
			it->second.pending = false;
			return true;
		}
		return false;
	};
	if (consume_if_pending()) {
		return true;
	}
	if (timeout <= Duration(0)) {
		return false;
	}
	cv_.wait_for(lock, stop, timeout, [&] {
		if (key.empty()) {
			return false;
		}
		const auto it = tenants_.find(key);
		return it != tenants_.end() && it->second.pending;
	});
	return consume_if_pending();
}

}  // namespace etrace::causality
