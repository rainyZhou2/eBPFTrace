#pragma once

#include <chrono>

#include "platform/time.h"

namespace etrace::agent::policy {

// Only the session's control thread can spend or recheck an activation.
class ActivationPermit {
public:
	using Clock = std::chrono::steady_clock;
	virtual ~ActivationPermit() = default;
	[[nodiscard]] virtual Clock::time_point acquire(Duration requested) = 0;
	[[nodiscard]] virtual bool current() const = 0;
};
}  // namespace etrace::agent::policy
