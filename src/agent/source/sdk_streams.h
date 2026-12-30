#pragma once

#include <chrono>
#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <vector>

namespace etrace::agent {

struct StreamPulse {
	std::string source, provider;
	uint64_t pulse = 0, last = 0, sent = 0, dropped = 0;
	bool closed = false;
	bool operator==(const StreamPulse&) const = default;
};

struct StreamLoss {
	std::string source, reason;
	uint64_t first = 0, last = 0;
};

class SdkStreams {
public:
	using Clock = std::chrono::steady_clock;
	struct Result {
		bool accepted = false, closed = false, empty = false;
		std::optional<StreamLoss> loss;
	};
	Result pulse(const StreamPulse& update, int pid, Clock::time_point now);
	bool accepts(const std::string& source, const std::string& provider, int pid, uint64_t sequence,
	             bool require_open = false) const;
	std::optional<StreamLoss> received(const std::string& source, uint64_t sequence);
	std::vector<StreamLoss> expire(Clock::time_point now, bool stopping = false);

private:
	struct State {
		StreamPulse pulse;
		int pid;
		Clock::time_point seen;
		uint64_t high = 0, count = 0;
		bool lost = false;
	};
	std::map<std::string, State> streams_;
};

}  // namespace etrace::agent
