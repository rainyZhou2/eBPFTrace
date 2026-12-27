#include "agent/source/scheduler/state_machine.h"

namespace etrace::agent::scheduler {

void StateMachine::accumulate(Entry& e, causality::v1::State st, uint64_t delta) {
	switch (st) {
		case causality::v1::RUNNING:
			e.totals.running_ns += delta;
			break;
		case causality::v1::BLOCKED:
			e.totals.blocked_ns += delta;
			break;
		case causality::v1::RUNNABLE:
			e.totals.runnable_ns += delta;
			break;
		case causality::v1::UNKNOWN:
		case causality::v1::EXITED:
		default:
			e.totals.unknown_ns += delta;
			break;
	}
}

TransitionRecord StateMachine::transition(const ThreadKey& k, causality::v1::State next, uint64_t ts_ns, uint32_t cpu) {
	auto& e = threads_[k];
	TransitionRecord rec{.thread = k,
	                     .previous = e.state,
	                     .next = next,
	                     .start_ns = e.since_ns,
	                     .end_ns = ts_ns,
	                     .cpu = cpu,
	                     .valid = false};
	if (!e.initialized) {
		e.initialized = true;
		e.state = next;
		e.since_ns = ts_ns;
		rec.previous = causality::v1::UNKNOWN;
		rec.start_ns = ts_ns;
		rec.valid = true;
		return rec;
	}
	if (ts_ns < e.since_ns) {
		e.state = causality::v1::UNKNOWN;
		e.since_ns = ts_ns;
		rec.next = causality::v1::UNKNOWN;
		return rec;
	}
	accumulate(e, e.state, ts_ns - e.since_ns);
	e.state = next;
	e.since_ns = ts_ns;
	rec.valid = true;
	return rec;
}

TransitionRecord StateMachine::on_switch_in(const ThreadKey& k, uint64_t ts_ns, uint32_t cpu) {
	auto it = threads_.find(k);
	if (it != threads_.end() && it->second.initialized &&
	    (it->second.state == causality::v1::RUNNING || it->second.state == causality::v1::BLOCKED)) {
		// Without switch-out or successful wakeup the runnable boundary is unknown.
		if (ts_ns >= it->second.since_ns) {
			accumulate(it->second, causality::v1::UNKNOWN, ts_ns - it->second.since_ns);
		}
		it->second.state = causality::v1::RUNNING;
		it->second.since_ns = ts_ns;
		return {.thread = k,
		        .previous = causality::v1::UNKNOWN,
		        .next = causality::v1::RUNNING,
		        .start_ns = ts_ns,
		        .end_ns = ts_ns,
		        .cpu = cpu,
		        .valid = true};
	}
	return transition(k, causality::v1::RUNNING, ts_ns, cpu);
}

TransitionRecord StateMachine::on_switch_out(const ThreadKey& k, uint64_t ts_ns, bool runnable, uint32_t cpu) {
	const auto next = runnable ? causality::v1::RUNNABLE : causality::v1::BLOCKED;
	auto it = threads_.find(k);
	if (it != threads_.end() && it->second.initialized && it->second.state != causality::v1::RUNNING &&
	    it->second.state != causality::v1::UNKNOWN) {
		if (ts_ns >= it->second.since_ns) {
			accumulate(it->second, causality::v1::UNKNOWN, ts_ns - it->second.since_ns);
		}
		it->second.state = next;
		it->second.since_ns = ts_ns;
		return {.thread = k,
		        .previous = causality::v1::UNKNOWN,
		        .next = next,
		        .start_ns = ts_ns,
		        .end_ns = ts_ns,
		        .cpu = cpu,
		        .valid = true};
	}
	return transition(k, next, ts_ns, cpu);
}

TransitionRecord StateMachine::on_wakeup(const ThreadKey& k, uint64_t ts_ns) {
	auto it = threads_.find(k);
	if (it == threads_.end() || !it->second.initialized) {
		return transition(k, causality::v1::RUNNABLE, ts_ns, 0);
	}
	// Repeated wakeups or wakeups while already RUNNABLE/RUNNING do not reopen intervals.
	if (it->second.state == causality::v1::RUNNABLE || it->second.state == causality::v1::RUNNING ||
	    it->second.state == causality::v1::EXITED) {
		return {.thread = k, .previous = it->second.state, .next = it->second.state, .valid = false};
	}
	return transition(k, causality::v1::RUNNABLE, ts_ns, 0);
}

TransitionRecord StateMachine::on_exit(const ThreadKey& k, uint64_t ts_ns) {
	return transition(k, causality::v1::EXITED, ts_ns, 0);
}

TransitionRecord StateMachine::on_gap(const ThreadKey& k, uint64_t ts_ns) {
	return transition(k, causality::v1::UNKNOWN, ts_ns, 0);
}

ThreadAccounting StateMachine::snapshot(const ThreadKey& k, uint64_t window_end_ns) const {
	auto it = threads_.find(k);
	if (it == threads_.end() || !it->second.initialized) {
		return {};
	}
	Entry copy = it->second;
	if (window_end_ns > copy.since_ns) {
		accumulate(copy, copy.state, window_end_ns - copy.since_ns);
	}
	return copy.totals;
}

causality::v1::State StateMachine::state(const ThreadKey& k) const {
	auto it = threads_.find(k);
	return it == threads_.end() ? causality::v1::UNKNOWN : it->second.state;
}

void StateMachine::erase(const ThreadKey& k) {
	threads_.erase(k);
}

}  // namespace etrace::agent::scheduler
