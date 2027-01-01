#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <mutex>
#include <stop_token>
#include <string>
#include <string_view>
#include <unordered_map>

#include "platform/time.h"

namespace etrace::causality {

class WakeHintChannel {
public:
	explicit WakeHintChannel(Duration min_interval = 50ms, size_t max_tenants = 1024);

	bool notify(std::string_view tenant);
	bool wait_or_sleep(std::stop_token stop, std::string_view tenant, Duration timeout);

private:
	struct TenantState {
		std::chrono::steady_clock::time_point last_notified{};
		bool initialized = false;
		bool pending = false;
	};

	Duration min_interval_;
	size_t max_tenants_;
	std::mutex mu_;
	std::condition_variable_any cv_;
	std::unordered_map<std::string, TenantState> tenants_;
};

}  // namespace etrace::causality
