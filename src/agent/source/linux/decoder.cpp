#include "agent/source/linux/decoder.h"

#include <linux/futex.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <format>
#include <map>
#include <unordered_map>
#include <utility>

#include "agent/source/linux/catalog.h"
#include "agent/source/linux/cgroup.h"
#include "agent/source/scheduler/state_machine.h"

namespace etrace::agent::linux_source {
namespace {
namespace v1 = causality::v1;
using scheduler::ThreadKey;
constexpr size_t max_entries = 16384;

void stamp(v1::ClockStamp* out, uint64_t ns) {
	out->set_domain("monotonic");
	out->set_raw_ns(ns);
}

void resource(v1::Event& event, std::string_view kind, const std::string& label, uint64_t gen = 0) {
	auto* id = event.add_resources();
	id->set_kind(std::string(kind));
	id->set_opaque_id(label);
	id->set_scope(event.host_id());
	id->set_generation(gen);
	id->set_partial(!gen);
}

void execution(v1::Event& e, v1::WorkKind kind, uint64_t end) {
	auto* slice = e.mutable_execution();
	slice->set_kind(kind);
	stamp(slice->mutable_end(), end);
}

void wait(v1::Event& e, const std::string& id, uint64_t end, v1::Outcome result,
          v1::Relation relation = v1::RELATION_UNSPECIFIED) {
	auto* w = e.mutable_wait();
	w->set_wait_id(id);
	w->set_outcome(result);
	w->set_mode(relation == v1::RELATION_UNSPECIFIED ? v1::OPAQUE : v1::ALL);
	w->set_completion_relation(relation);
	stamp(w->mutable_end(), end);
	if (relation == v1::SCHED_WAKE) {
		*w->add_prerequisites() = e.actor();
	} else if (relation == v1::LOCK_RELEASE) {
		*w->add_prerequisites() = e.resources(0);
	}
}

std::string operation(const linux_record& r) {
	return std::format("{}:{}:{}:{}", r.tgid, r.tid, r.start, r.ts);
}

struct Thread {
	uint64_t last = 0;
	std::string wait_id;
	std::string runnable;
	linux_record call{};
	linux_record lock{};
	uint64_t generation = 0;
	linux_record memory{};
	unsigned nesting = 0;
};

struct Lock {
	uint64_t generation;
	std::string identity;
	ThreadKey owner;
	uint64_t unlocking = 0;
	linux_record handoff{};
	uint64_t handoff_end = 0;
	uint64_t release = 0;
	std::string token;
};

struct Observations {
	scheduler::StateMachine scheduler;
	std::unordered_map<ThreadKey, Thread, scheduler::ThreadKeyHash> threads;
	std::map<std::pair<uint32_t, uint64_t>, Lock> locks;
	std::map<std::pair<uint32_t, uint64_t>, linux_record> requests;
	std::map<std::pair<uint32_t, uint64_t>, uint64_t> throttled;
};

}  // namespace

struct Decoder::State {
	causality::SourceConfig cfg;
	causality::IEventSink& sink;
	const uint64_t tick = 1000000000ULL / std::max(1L, sysconf(_SC_CLK_TCK));
	uint64_t epoch = 0;
	Observations data;
	bool invalid = false;
	uint32_t sent = 0;
	std::chrono::steady_clock::time_point reset{};
	std::chrono::steady_clock::time_point next_report{};
	struct Gap {
		uint64_t count = 0;
		std::string reason;
	};
	std::array<Gap, names.size()> gaps;

	v1::Event event(SourceId source, uint64_t ts, const linux_record* r = nullptr) const {
		v1::Event e;
		e.mutable_id()->set_source_instance(std::string(names[source]));
		e.set_schema_version(1);
		e.set_host_id(cfg.host_id);
		e.set_job_id(cfg.job_id);
		e.set_provider("etrace-linux");
		e.set_policy_epoch(epoch);
		stamp(e.mutable_stamp(), ts);
		if (r) {
			auto* actor = e.mutable_actor();
			actor->set_scope(cfg.host_id);
			actor->set_kind("thread");
			actor->set_opaque_id(std::format("{}:{}", r->tgid, r->tid));
			actor->set_generation(r->start / tick * tick);
			actor->set_partial(!actor->generation());
		}
		return e;
	}

	void miss(SourceId source, std::string_view reason, uint64_t count = 1) {
		auto& gap = gaps[source];
		if (!gap.count)
			gap.reason = reason;
		gap.count += count;
		invalid = true;
	}

	void flush_gaps(uint64_t now, bool force = false) {
		const auto time = std::chrono::steady_clock::now();
		if (!force && time < next_report)
			return;
		for (size_t i = 0; i < gaps.size(); ++i) {
			auto& pending = gaps[i];
			if (!pending.count)
				continue;
			next_report = time + std::chrono::milliseconds(50);
			auto e = event(static_cast<SourceId>(i), now);
			e.mutable_gap()->set_reason(std::format("{}:{}", pending.reason, pending.count));
			if (!sink.emit(std::move(e)).ok())
				break;
			pending = {};
		}
	}

	bool admitted(SourceId source, uint64_t ts) {
		auto now = std::chrono::steady_clock::now();
		if (now >= reset) {
			sent = 0;
			reset = now + std::chrono::seconds(1);
			flush_gaps(ts);
		}
		if (sent >= cfg.max_events_per_second) {
			miss(source, "event_budget");
			return false;
		}
		if (gaps[source].count) {
			flush_gaps(ts);
			if (gaps[source].count) {
				miss(source, "sink_backpressure");
				return false;
			}
		}
		if (invalid) {
			data = {};
			invalid = false;
		}
		return true;
	}

	void send(SourceId source, v1::Event e) {
		if (sent >= cfg.max_events_per_second) {
			miss(source, "event_budget");
		} else {
			++sent;
			if (!sink.emit(std::move(e)).ok())
				miss(source, "sink_backpressure");
		}
	}

	void schedule(const linux_record& r, const ThreadKey& k, Thread& state) {
		auto& sm = data.scheduler;
		auto e = event(sched, r.ts, &r);
		if (r.cgroup)
			resource(e, "cgroup_cpu", std::to_string(r.cgroup));
		if (r.kind == LS_WAKING) {
			auto* tr = e.mutable_transition();
			tr->set_previous(sm.state(k));
			tr->set_next(sm.state(k));
			tr->set_reason("sched_waking");
			if (r.object)
				resource(e, "wake_context", std::format("{}:{}", r.object >> 32, uint32_t(r.object)));
			send(sched, std::move(e));
			return;
		}
		if (r.kind == LS_FORK || r.kind == LS_EXEC) {
			sm.erase(k);
			state = {};
			if (r.kind == LS_EXEC) {
				data.locks.clear();
				auto* tr = e.mutable_transition();
				tr->set_previous(v1::UNKNOWN);
				tr->set_next(v1::UNKNOWN);
				tr->set_reason("sched_process_exec");
			} else {
				*e.mutable_lifecycle()->mutable_resource() = e.actor();
				e.mutable_lifecycle()->set_action(v1::ResourceLifecycle::CREATE);
			}
			send(sched, std::move(e));
			return;
		}
		scheduler::TransitionRecord rec;
		std::string reason;
		switch (r.kind) {
			case LS_IN:
				rec = sm.on_switch_in(k, r.ts, r.cpu);
				reason = "sched_switch_in";
				break;
			case LS_SLEEP:
			case LS_PREEMPT:
				rec = sm.on_switch_out(k, r.ts, r.kind == LS_PREEMPT, r.cpu);
				reason = r.kind == LS_PREEMPT ? "sched_preempt" : "sched_block";
				break;
			case LS_EXIT:
				rec = sm.on_exit(k, r.ts);
				reason = "sched_process_exit";
				break;
			default:
				rec = sm.on_wakeup(k, r.ts);
				reason = r.kind == LS_NEW ? "sched_wakeup_new" : "sched_wakeup";
		}
		if (!rec.valid)
			return;
		auto* tr = e.mutable_transition();
		tr->set_previous(rec.previous);
		tr->set_next(rec.next);
		tr->set_reason(reason);
		tr->set_cpu(r.cpu);
		if (rec.next == v1::BLOCKED) {
			state.wait_id = operation(r);
			tr->set_wait_id(state.wait_id);
		}
		if (rec.next == v1::RUNNABLE) {
			state.runnable = operation(r);
			tr->set_runnable_id(state.runnable);
			if (rec.previous == v1::BLOCKED)
				tr->set_wait_id(state.wait_id);
		} else if (rec.previous == v1::RUNNABLE && rec.next == v1::RUNNING) {
			tr->set_runnable_id(state.runnable);
		}
		send(sched, std::move(e));
		if (rec.start_ns < rec.end_ns && rec.previous != v1::UNKNOWN) {
			auto interval = event(sched, rec.start_ns, &r);
			if (r.cgroup)
				resource(interval, "cgroup_cpu", std::to_string(r.cgroup));
			if (rec.previous == v1::BLOCKED && rec.next == v1::RUNNABLE) {
				wait(interval, state.wait_id, r.ts, v1::SATISFIED, v1::SCHED_WAKE);
				send(sched, std::move(interval));
			} else if (rec.previous == v1::RUNNING ||
			           (rec.previous == v1::RUNNABLE && rec.next == v1::RUNNING)) {
				execution(interval, rec.previous == v1::RUNNING ? v1::CPU_EXECUTION : v1::CPU_RUNNABLE,
				          r.ts);
				send(sched, std::move(interval));
			}
		}
		if (r.kind == LS_EXIT) {
			auto exit = event(sched, r.ts, &r);
			*exit.mutable_lifecycle()->mutable_resource() = exit.actor();
			exit.mutable_lifecycle()->set_action(v1::ResourceLifecycle::DESTROY);
			send(sched, std::move(exit));
			if (k.tgid == k.tid) {
				std::erase_if(data.locks, [&](const auto& item) { return item.first.first == k.tgid; });
			}
			sm.erase(k);
			data.threads.erase(k);
		}
	}

	void futex_event(const linux_record& r, Thread& thread) {
		if (r.kind == LS_FUTEX) {
			thread.call = r;
			return;
		}
		auto begin = std::exchange(thread.call, {});
		if (!begin.ts || begin.ts > r.ts)
			return;
		auto e = event(futex, begin.ts, &r);
		const int op = static_cast<int>(begin.value) & FUTEX_CMD_MASK;
		const bool priv = (begin.value & FUTEX_PRIVATE_FLAG) != 0;
		resource(e, priv ? "private_futex" : "shared_futex", operation(begin));
		if (op == FUTEX_WAIT || op == FUTEX_WAIT_BITSET) {
			const auto result = r.value == 0                           ? v1::SATISFIED
			                    : r.value == -ETIMEDOUT                ? v1::TIMED_OUT
			                    : r.value == -EINTR || r.value == -512 ? v1::CANCELLED
			                                                           : v1::ERROR;
			wait(e, operation(begin), r.ts, result);
		} else {
			resource(e, op == FUTEX_WAKE || op == FUTEX_WAKE_BITSET ? "futex_wake" : "futex_unknown",
			         std::format("{}:{}", op, r.value));
			execution(e, v1::RESOURCE_SERVICE, r.ts);
		}
		send(futex, std::move(e));
	}

	void acquire(const linux_record& begin, uint64_t end, Lock& lock) {
		auto e = event(mutex, end, &begin);
		resource(e, "lock", lock.identity, lock.generation);
		auto* sync = e.mutable_synchronization();
		sync->set_action(v1::Synchronization::ACQUIRE);
		sync->set_outcome(v1::SATISFIED);
		if (lock.release >= begin.ts && lock.release <= end && !lock.token.empty()) {
			auto w = event(mutex, begin.ts, &begin);
			*w.add_resources() = e.resources(0);
			wait(w, lock.token, end, v1::SATISFIED, v1::LOCK_RELEASE);
			send(mutex, std::move(w));
			sync->set_matched_operation(lock.token);
		}
		lock.token.clear();
		lock.owner = {begin.tgid, begin.tid, begin.start};
		send(mutex, std::move(e));
	}

	void lock_event(const linux_record& r, const ThreadKey& key, Thread& thread) {
		if (r.kind == LS_INIT || r.kind == LS_DESTROY || r.kind == LS_LOCK || r.kind == LS_UNLOCK) {
			if (thread.lock.ts)
				miss(mutex, "nested_mutex_call");
			thread.lock = r;
			auto it = data.locks.find({r.tgid, r.object});
			thread.generation = it == data.locks.end() ? 0 : it->second.generation;
			if (r.kind == LS_UNLOCK && it != data.locks.end() && it->second.owner == key) {
				it->second.unlocking = r.ts;
			}
			return;
		}
		auto begin = std::exchange(thread.lock, {});
		if (!begin.ts || begin.kind + 1 != r.kind || !begin.object || r.ts < begin.ts)
			return;
		auto addr = std::pair{r.tgid, uint64_t(begin.object)};
		auto e = event(mutex, r.ts, &r);
		if (r.kind == LS_INIT_END && !r.value) {
			data.locks.erase(addr);
			if (!begin.value) {
				if (data.locks.size() >= max_entries) {
					miss(mutex, "lock_capacity");
					return;
				}
				data.locks.try_emplace(addr, Lock{r.ts, operation(begin)});
				thread.generation = r.ts;
			}
		}
		auto it = data.locks.find(addr);
		Lock* lock =
		        it != data.locks.end() && it->second.generation == thread.generation ? &it->second : nullptr;
		resource(e, "lock", lock ? lock->identity : operation(begin), lock ? lock->generation : 0);
		if (r.kind == LS_INIT_END || r.kind == LS_DESTROY_END) {
			if (r.value || !lock)
				return;
			auto* life = e.mutable_lifecycle();
			*life->mutable_resource() = e.resources(0);
			life->set_action(r.kind == LS_INIT_END ? v1::ResourceLifecycle::CREATE
			                                       : v1::ResourceLifecycle::DESTROY);
			if (r.kind == LS_DESTROY_END)
				data.locks.erase(it);
			send(mutex, std::move(e));
			return;
		}
		if (lock && r.kind == LS_LOCK_END && !r.value) {
			// The waiter may return on another CPU before the unlock uretprobe.
			if (lock->unlocking) {
				if (lock->handoff.ts) {
					miss(mutex, "ambiguous_mutex_handoff");
					return;
				}
				lock->handoff = begin;
				lock->handoff_end = r.ts;
				return;
			}
			return acquire(begin, r.ts, *lock);
		}
		auto* sync = e.mutable_synchronization();
		sync->set_action(r.kind == LS_LOCK_END ? v1::Synchronization::ACQUIRE : v1::Synchronization::RELEASE);
		sync->set_outcome(r.value ? v1::ERROR : v1::SATISFIED);
		if (r.kind == LS_UNLOCK_END && lock && lock->owner == key && lock->unlocking == begin.ts) {
			lock->unlocking = 0;
			if (r.value) {
				if (lock->handoff.ts)
					miss(mutex, "failed_unlock_handoff");
			} else {
				lock->token = operation(begin);
				lock->release = begin.ts;
				lock->owner = {};
				sync->set_matched_operation(lock->token);
				stamp(e.mutable_stamp(), begin.ts);
				send(mutex, std::move(e));
				if (lock->handoff.ts) {
					auto handoff = std::exchange(lock->handoff, {});
					acquire(handoff, lock->handoff_end, *lock);
				}
				return;
			}
		}
		send(mutex, std::move(e));
	}

	void memory_event(const linux_record& r, Thread& state) {
		if (r.kind == LS_RECLAIM) {
			if (state.nesting++ == 0)
				state.memory = r;
			return;
		}
		if (!state.nesting || --state.nesting)
			return;
		auto begin = state.memory;
		auto e = event(reclaim, begin.ts, &r);
		resource(e, "direct_reclaim", operation(begin), begin.ts);
		if (begin.cgroup)
			resource(e, "cgroup_memory", std::to_string(begin.cgroup));
		execution(e, v1::RESOURCE_SERVICE, r.ts);
		send(reclaim, std::move(e));
	}

	void block_event(const linux_record& r) {
		auto key = std::pair{r.cpu, uint64_t(r.object)};
		auto& requests = data.requests;
		auto it = requests.find(key);
		if (r.kind == LS_ISSUE) {
			if (!r.object || r.value < 0 || requests.size() >= max_entries || it != requests.end()) {
				miss(block, "ambiguous_or_full_request_table");
				return;
			}
			requests.emplace(key, r);
			return;
		}
		if (it == requests.end())
			return;
		auto& begin = it->second;
		if (r.kind == LS_REQUEUE || r.ts < begin.ts || r.value < 0 || r.value > begin.value) {
			requests.erase(it);
			miss(block, "request_requeued_or_incomplete");
			return;
		}
		begin.value -= r.value;
		if (begin.value)
			return;
		auto e = event(block, begin.ts);
		resource(e, "block_request", std::format("{}:{}", r.cpu, begin.ts), begin.ts);
		execution(e, v1::RESOURCE_SERVICE, r.ts);
		requests.erase(it);
		send(block, std::move(e));
	}

	void throttle_event(const linux_record& r) {
		auto key = std::pair{r.cpu, uint64_t(r.cgroup)};
		if (r.kind == LS_THROTTLE) {
			if (data.throttled.size() >= max_entries) {
				miss(quota_id, "throttle_capacity");
				return;
			}
			data.throttled[key] = r.ts;
			return;
		}
		auto start = data.throttled.extract(key);
		if (!start || start.mapped() >= r.ts)
			return;
		auto e = event(quota_id, start.mapped());
		resource(e, "cgroup_cpu", std::to_string(r.cgroup));
		resource(e, "cfs_rq_candidate", std::to_string(r.cpu));
		execution(e, v1::RESOURCE_SERVICE, r.ts);
		send(quota_id, std::move(e));
	}

	void consume(const linux_record& r) {
		auto source = source_id(r.kind);
		if (!admitted(source, r.ts))
			return;
		if (source == block)
			return block_event(r);
		if (source == quota_id)
			return throttle_event(r);
		ThreadKey key{r.tgid, r.tid, r.start};
		if (!r.start || !r.tgid || !r.tid ||
		    (!data.threads.contains(key) && data.threads.size() >= max_entries)) {
			miss(source, "thread_identity_or_capacity");
			return;
		}
		auto& thread = data.threads[key];
		if (r.ts < thread.last) {
			miss(source, "out_of_order");
			return;
		}
		thread.last = r.ts;
		switch (source) {
			case sched:
				return schedule(r, key, thread);
			case futex:
				return futex_event(r, thread);
			case mutex:
				return lock_event(r, key, thread);
			case reclaim:
				return memory_event(r, thread);
			default:
				return;
		}
	}
};

Decoder::Decoder(const causality::SourceConfig& cfg, causality::IEventSink& sink)
    : state_(std::make_unique<State>(cfg, sink)) {}
Decoder::~Decoder() = default;

void Decoder::consume(const linux_record& record) {
	state_->consume(record);
}

void Decoder::configure(uint64_t epoch, uint32_t events_per_second) {
	state_->epoch = epoch;
	state_->cfg.max_events_per_second = events_per_second;
	state_->invalid = true;
}

void Decoder::lost(uint64_t now, uint64_t count, std::string_view reason) {
	if (count) {
		for (size_t i = 0; i < names.size(); ++i)
			state_->miss(static_cast<SourceId>(i), reason, count);
	}
	state_->flush_gaps(now, count == 0);
}

void Decoder::quota(const QuotaSample& sample) {
	if (!state_->admitted(quota_id, sample.end))
		return;
	auto e = state_->event(quota_id, sample.begin);
	resource(e, "cgroup_cpu", std::to_string(sample.id));
	resource(e, "cpu_stat_delta", std::format("{}:{}", sample.delta.count, sample.delta.throttled_us));
	resource(e, "cpu_max", std::format("{}:{}", sample.delta.quota_us, sample.delta.period_us));
	if (!sample.cpus.empty() && sample.cpus.size() <= 256)
		resource(e, "cpuset", sample.cpus);
	if (!sample.affinity.empty() && sample.affinity.size() <= 256)
		resource(e, "cpu_affinity", sample.affinity);
	execution(e, v1::RESOURCE_SERVICE, sample.end);
	state_->send(quota_id, std::move(e));
}

}  // namespace etrace::agent::linux_source
