#pragma once

#include <string_view>

namespace etrace::agent::delivery {

enum class Payload { profile, facts, outcome };

// Must not wait for disk or network. The caller retains both byte ranges.
class Mirror {
public:
	virtual ~Mirror() = default;
	virtual void offer(Payload kind, std::string_view id, std::string_view bytes) noexcept = 0;
};
}  // namespace etrace::agent::delivery
