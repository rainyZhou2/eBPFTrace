#include "agent/source/sdk_streams.h"

namespace etrace::agent {

SdkStreams::Result SdkStreams::pulse(const StreamPulse& p, int pid, Clock::time_point now) {
	if (pid <= 0 || !p.pulse || p.source.empty() || p.source.size() > 256 || p.provider.empty() ||
	    p.sent > p.last || p.dropped != p.last - p.sent)
		return {};
	auto it = streams_.find(p.source);
	if (it == streams_.end()) {
		if (streams_.size() >= 1024)
			return {};
		it = streams_.emplace(p.source, State{{}, pid, now}).first;
	}
	auto& s = it->second;
	if (s.pid != pid)
		return {};
	if (s.pulse == p)
		return {.accepted = true};
	if (s.pulse.closed || p.pulse <= s.pulse.pulse || p.last < s.high || p.dropped < s.pulse.dropped ||
	    p.sent < s.pulse.sent || (s.pulse.pulse && s.pulse.provider != p.provider))
		return {};
	Result result{.accepted = true};
	if (!s.pulse.pulse && (p.closed || p.last)) {
		result.loss = StreamLoss{p.source, "sdk_open_missing"};
		s.high = p.last;
		s.lost = true;
	} else if (p.last > s.high) {
		result.loss = StreamLoss{p.source, "sdk_sequence_gap", s.high + 1, p.last};
		s.high = p.last;
		s.lost = true;
	} else if (!s.lost && (p.dropped || p.sent != s.count)) {
		result.loss = StreamLoss{p.source, "sdk_counter_mismatch"};
		s.lost = true;
	}
	s.pulse = p;
	s.seen = now;
	result.closed = p.closed && !s.lost;
	result.empty = result.closed && !p.last;
	return result;
}

bool SdkStreams::accepts(const std::string& source, const std::string& provider, int pid, uint64_t sequence,
                         bool require_open) const {
	const auto it = streams_.find(source);
	if (it == streams_.end())
		return !require_open;
	const auto& s = it->second;
	return s.pid == pid && s.pulse.provider == provider && !s.pulse.closed && sequence > s.high;
}

std::optional<StreamLoss> SdkStreams::received(const std::string& source, uint64_t sequence) {
	auto it = streams_.find(source);
	if (it == streams_.end())
		return {};
	auto& s = it->second;
	if (sequence <= s.high)
		return {};
	const auto first = s.high + 1;
	s.high = sequence;
	++s.count;
	if (first == sequence)
		return {};
	s.lost = true;
	return StreamLoss{source, "sdk_sequence_gap", first, sequence - 1};
}

std::vector<StreamLoss> SdkStreams::expire(Clock::time_point now, bool stopping) {
	std::vector<StreamLoss> result;
	for (auto it = streams_.begin(); it != streams_.end();) {
		auto& s = it->second;
		if (!stopping && now - s.seen < std::chrono::seconds(15)) {
			++it;
			continue;
		}
		if (!s.pulse.closed)
			result.push_back(
			        {it->first, stopping ? "sdk_shutdown_without_close" : "sdk_heartbeat_timeout"});
		it = streams_.erase(it);
	}
	return result;
}

}  // namespace etrace::agent
