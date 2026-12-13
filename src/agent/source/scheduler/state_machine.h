#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <unordered_map>

#include "causality/v1/events.pb.h"

namespace etrace::agent::scheduler {

struct ThreadAccounting {
	uint64_t running_ns = 0;
	uint64_t blocked_ns = 0;
	uint64_t runnable_ns = 0;
	uint64_t unknown_ns = 0;

	uint64_t total_ns() const noexcept { return running_ns + blocked_ns + runnable_ns + unknown_ns; }
};

struct ThreadKey {
	uint32_t tgid = 0;
	uint32_t tid = 0;
	uint64_t start_time_ns = 0;

	bool operator==(const ThreadKey&) const = default;
};

struct ThreadKeyHash {
	size_t operator()(const ThreadKey& k) const noexcept {
		return (static_cast<size_t>(k.tgid) << 32) ^ k.tid ^ static_cast<size_t>(k.start_time_ns);
	}
};

struct TransitionRecord {
	ThreadKey thread;
	causality::v1::State previous = causality::v1::UNKNOWN;
	causality::v1::State next = causality::v1::UNKNOWN;
	uint64_t start_ns = 0;
	uint64_t end_ns = 0;
	uint32_t cpu = 0;
	bool valid = false;
};

// Tracks per-thread scheduler state transitions with wall-time conservation
// and explicit UNKNOWN degradation on event gaps or contradictory transitions.
class StateMachine {
public:
	TransitionRecord on_switch_in(const ThreadKey& k, uint64_t ts_ns, uint32_t cpu);
	TransitionRecord on_switch_out(const ThreadKey& k, uint64_t ts_ns, bool runnable, uint32_t cpu);
	TransitionRecord on_wakeup(const ThreadKey& k, uint64_t ts_ns);
	TransitionRecord on_exit(const ThreadKey& k, uint64_t ts_ns);
	TransitionRecord on_gap(const ThreadKey& k, uint64_t ts_ns);

	// Advances accounting up to window_end_ns without losing active state.
	ThreadAccounting snapshot(const ThreadKey& k, uint64_t window_end_ns) const;
	causality::v1::State state(const ThreadKey& k) const;
	void erase(const ThreadKey& k);

private:
	struct Entry {
		causality::v1::State state = causality::v1::UNKNOWN;
		uint64_t since_ns = 0;
		bool initialized = false;
		ThreadAccounting totals;
	};

	static void accumulate(Entry& e, causality::v1::State st, uint64_t delta);
	TransitionRecord transition(const ThreadKey& k, causality::v1::State next, uint64_t ts_ns, uint32_t cpu);

	std::unordered_map<ThreadKey, Entry, ThreadKeyHash> threads_;
};

}  // namespace etrace::agent::scheduler
