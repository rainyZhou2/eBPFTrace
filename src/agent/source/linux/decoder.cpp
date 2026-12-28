#include "agent/source/linux/decoder.h"
#include "agent/source/process_scope.h"

#include <unistd.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <format>
#include <map>
#include <unordered_map>
#include <utility>

#include "agent/source/linux/attribution.h"
#include "agent/source/linux/cgroup.h"
#include "agent/source/scheduler/state_machine.h"
#include "platform/hex.h"

namespace etrace::agent::linux_source {
namespace {
namespace v1 = causality::v1;
using scheduler::ThreadKey;

void stamp(v1::ClockStamp* out, uint64_t ns) {
	out->set_domain("monotonic");
	out->set_raw_ns(ns);
}

enum class LockKind { mutex, rw, spin };

LockKind family(unsigned kind) {
	if (kind >= LS_SPIN_INIT && kind <= LS_SPIN_UNLOCK_END)
		return LockKind::spin;
	if (kind >= LS_RW_INIT && kind <= LS_RW_UNLOCK_END)
		return LockKind::rw;
	return LockKind::mutex;
}

unsigned lock_action(unsigned kind) {
	switch (kind) {
		case LS_RW_INIT:
		case LS_SPIN_INIT:
			return LS_INIT;
		case LS_RW_DESTROY:
		case LS_SPIN_DESTROY:
			return LS_DESTROY;
		case LS_READ_LOCK:
		case LS_WRITE_LOCK:
		case LS_SPIN_LOCK:
			return LS_LOCK;
		case LS_RW_UNLOCK:
		case LS_SPIN_UNLOCK:
			return LS_UNLOCK;
		default:
			return kind;
	}
}

bool entering_lock(unsigned kind) {
	return kind == LS_INIT || kind == LS_LOCK || kind == LS_UNLOCK || kind == LS_DESTROY ||
	       (kind >= LS_RW_INIT && kind <= LS_SPIN_UNLOCK && (kind - LS_RW_INIT) % 2 == 0);
}

void lock_mode(v1::Event& e, unsigned kind) {
	if (kind == LS_SPIN_LOCK || kind == LS_READ_LOCK || kind == LS_WRITE_LOCK)
		resource(e, "lock_mode", kind == LS_SPIN_LOCK ? "spin" : kind == LS_READ_LOCK ? "read" : "write");
}

struct Thread {
	uint64_t last = 0;
	std::string wait_id;
	std::string runnable;
	linux_record call{};
	linux_record lock{};
	linux_record driver_ioctl{};
	linux_record klock{};
	linux_record pcache{};
	linux_record tcp_send{};
	linux_record epoll_call{};
	linux_record rdma_call{};
	std::string uring_ring;
	uint64_t generation = 0;
	linux_record placement{};
	std::vector<linux_record> services;
};

struct Lock {
	uint64_t generation;
	std::string identity;
	LockKind family;
	unsigned owner_mode = 0;
	ThreadKey owner;
	uint64_t unlocking = 0;
	linux_record handoff{};
	uint64_t handoff_end = 0;
	uint64_t release = 0;
	std::string token;
};

struct Bio {
	linux_record begin;
	uint64_t completed = 0;
	bool merged = false;
};

struct Request {
	linux_record issue;
	int64_t remaining;
	uint64_t last;
};

struct Observations {
	scheduler::StateMachine scheduler;
	std::unordered_map<ThreadKey, Thread, scheduler::ThreadKeyHash> threads;
	std::map<std::pair<uint32_t, uint64_t>, Lock> locks;
	std::map<std::pair<uint32_t, uint64_t>, Request> requests;
	std::map<uint64_t, linux_record> uvm_faults;
	std::map<std::pair<uint64_t, uint64_t>, linux_record> uring_requests;
	Runqueues queues;
	std::map<uint32_t, std::vector<linux_record>> interrupts;
	std::map<uint64_t, Bio> bios;
	size_t pending = 0;
};

}  // namespace

struct Decoder::State {
	causality::SourceConfig cfg;
	causality::IEventSink& sink;
	HostScopes scopes{cfg.proc_root};
	const uint64_t tick = 1000000000ULL / std::max(1L, sysconf(_SC_CLK_TCK));
	const std::string salt = random_hex(16);
	uint64_t epoch = 0;
	Observations data;
	Membership labels;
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
			if (source != sched && source != detail)
				return e;
			if (r->cgroup && r->cgroup_generation)
				resource(e, "cgroup", std::to_string(r->cgroup), r->cgroup_generation);
			if (r->cgroup && labels.id == r->cgroup) {
				if (!labels.container.empty())
					resource(e, "container_id", labels.container);
				if (!labels.pod_uid.empty())
					resource(e, "pod_uid", labels.pod_uid);
			}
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
			if (e.actor().kind() == "thread" && !scopes.bind(e)) {
				e.mutable_actor()->set_partial(true);
				if (e.has_lifecycle() &&
				    causality::key(e.lifecycle().resource()) == causality::key(e.actor()))
					e.mutable_lifecycle()->mutable_resource()->set_partial(true);
			}
			if (!sink.emit(std::move(e)).ok())
				miss(source, "sink_backpressure");
		}
	}

	void schedule(const linux_record& r, const ThreadKey& k, Thread& state) {
		auto& sm = data.scheduler;
		auto e = event(sched, r.ts, &r);
		if (r.cgroup)
			resource(e, "cgroup_cpu", std::to_string(r.cgroup));
		if (r.flags & LS_PRIORITY)
			resource(e, "sched_priority", std::to_string(r.priority));
		if (source_id(r.kind) == detail) {
			e.mutable_id()->set_source_instance(std::string(names[detail]));
			auto* tr = e.mutable_transition();
			tr->set_previous(sm.state(k));
			tr->set_next(sm.state(k));
			if (r.kind == LS_PI_PRIORITY) {
				tr->set_reason("sched_pi_setprio");
				if (r.object)
					resource(e, "pi_donor_priority", std::to_string(r.peer_priority));
			} else {
				tr->set_reason(r.kind == LS_MIGRATE ? "sched_migrate_task" : "cgroup_attach_task");
				if (r.kind == LS_MIGRATE)
					tr->set_cpu(r.queue_cpu);
				state.placement.flags &= ~LS_PLACED;
				if (r.kind == LS_CGROUP_MOVE && r.value)
					for (auto& [key, thread] : data.threads)
						if (key.tgid == k.tgid)
							thread.placement.flags &= ~LS_PLACED;
			}
			send(detail, std::move(e));
			return;
		}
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
			discard_calls(state);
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
				reason = r.kind != LS_PREEMPT          ? "sched_block"
				         : r.flags & LS_SWITCH_PREEMPT ? "sched_preempt"
				                                       : "sched_runnable_switch";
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
		if (r.kind == LS_WAKE || r.kind == LS_NEW) {
			if (r.flags & LS_PLACED)
				tr->set_cpu(r.queue_cpu);
		} else {
			tr->set_cpu(r.cpu);
		}
		if (rec.next == v1::BLOCKED) {
			state.wait_id = operation(r);
			tr->set_wait_id(state.wait_id);
		}
		if (rec.next == v1::RUNNABLE) {
			state.placement = r;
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
				if (!state.uring_ring.empty()) {
					resource(interval, "io_uring_ring", state.uring_ring, 1);
					state.uring_ring.clear();
				}
				wait(interval, state.wait_id, r.ts, v1::SATISFIED, v1::SCHED_WAKE);
				send(sched, std::move(interval));
			} else if (rec.previous == v1::RUNNING ||
			           (rec.previous == v1::RUNNABLE && rec.next == v1::RUNNING)) {
				if (rec.previous == v1::RUNNABLE)
					data.queues.describe(state.placement, r, interval);
				else
					resource(interval, "cpu", std::to_string(r.cpu));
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
			discard_calls(state);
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
		futex_call(e, begin, r, salt);
		send(futex, std::move(e));
	}

	void paired_slot_event(const linux_record& r, linux_record& slot, SourceId source, unsigned enter_kind) {
		if (r.kind == enter_kind) {
			slot = r;
			return;
		}
		auto begin = std::exchange(slot, {});
		if (!begin.ts || begin.kind != enter_kind || begin.ts > r.ts)
			return;
		auto e = event(source, begin.ts, &begin);
		switch (enter_kind) {
			case LS_NV_IOCTL:
			case LS_UVM_IOCTL:
				driver_ioctl_interval(e, begin, r);
				break;
			case LS_KLOCK_WAIT:
				kernel_lock_interval(e, begin, r, salt);
				break;
			case LS_PCACHE_WAIT:
				page_cache_interval(e, begin, r, salt);
				break;
			case LS_TCP_SEND_WAIT:
				tcp_send_interval(e, begin, r);
				break;
			case LS_EPOLL_WAIT:
				epoll_interval(e, begin, r);
				break;
			case LS_RDMA_CQ_WAIT:
			case LS_RDMA_REG_MR:
				rdma_verbs_interval(e, begin, r, salt);
				break;
			default:
				return;
		}
		send(source, std::move(e));
	}

	void uvm_fault_event(const linux_record& r) {
		if (r.kind == LS_UVM_FAULT) {
			if (data.uvm_faults.size() >= max_entries && !data.uvm_faults.contains(r.object)) {
				miss(uvm, "uvm_fault_capacity");
				return;
			}
			data.uvm_faults[r.object] = r;
			return;
		}
		auto it = data.uvm_faults.find(r.object);
		if (it == data.uvm_faults.end())
			return;
		auto begin = it->second;
		data.uvm_faults.erase(it);
		if (!begin.ts || begin.ts >= r.ts)
			return;
		auto e = event(uvm, begin.ts);
		resource(e, "gpu_uvm_fault", std::format("uvm:{}:{}", r.cpu, begin.ts), begin.ts);
		if (begin.object)
			resource(e, "gpu_uvm_domain", opaque_token(salt, 2, begin.object), 1);
		resource(e, "cpu", std::to_string(r.cpu));
		execution(e, v1::RESOURCE_SERVICE, r.ts);
		send(uvm, std::move(e));
	}

	void uring_complete_event(const linux_record& r) {
		auto key = std::pair{uint64_t(r.object), uint64_t(r.sequence)};
		auto it = data.uring_requests.find(key);
		if (it == data.uring_requests.end())
			return;
		auto begin = it->second;
		data.uring_requests.erase(it);
		if (!begin.ts || begin.ts >= r.ts)
			return;
		auto e = event(uring, begin.ts, &begin);
		const auto ring_id = opaque_token(salt, begin.tgid, begin.object);
		const auto req_id = std::format("{}:{}:{}", ring_id, begin.sequence, begin.ts);
		resource(e, "io_uring_req", req_id, begin.ts);
		resource(e, "io_uring_ring", ring_id, 1);
		resource(e, "io_uring_opcode", std::to_string(begin.value));
		resource(e, "io_uring_result", r.value < 0 ? "error" : "ok");
		execution(e, v1::RESOURCE_SERVICE, r.ts);
		send(uring, std::move(e));
	}

	void acquire(const linux_record& begin, uint64_t end, Lock& lock) {
		auto source = source_id(begin.kind);
		auto e = event(source, end, &begin);
		resource(e, "lock", lock.identity, lock.generation);
		lock_mode(e, begin.kind);
		auto* sync = e.mutable_synchronization();
		sync->set_action(v1::Synchronization::ACQUIRE);
		sync->set_outcome(v1::SATISFIED);
		if (lock.release >= begin.ts && lock.release <= end && !lock.token.empty() &&
		    !(lock.owner_mode == LS_READ_LOCK && begin.kind == LS_READ_LOCK)) {
			auto w = event(source, begin.ts, &begin);
			*w.add_resources() = e.resources(0);
			lock_mode(w, begin.kind);
			wait(w, lock.token, end, v1::SATISFIED, v1::LOCK_RELEASE);
			send(source, std::move(w));
			sync->set_matched_operation(lock.token);
		}
		lock.token.clear();
		lock.owner = {begin.tgid, begin.tid, begin.start};
		lock.owner_mode = begin.kind;
		send(source, std::move(e));
	}

	void lock_event(const linux_record& r, const ThreadKey& key, Thread& thread) {
		const auto source = source_id(r.kind);
		if (entering_lock(r.kind)) {
			if (thread.lock.ts)
				miss(source, "nested_mutex_call");
			thread.lock = r;
			auto it = data.locks.find({r.tgid, r.object});
			thread.generation = it == data.locks.end() ? 0 : it->second.generation;
			if (lock_action(r.kind) == LS_UNLOCK && it != data.locks.end() && it->second.owner == key &&
			    it->second.family == family(r.kind)) {
				it->second.unlocking = r.ts;
			}
			return;
		}
		auto begin = std::exchange(thread.lock, {});
		if (!begin.ts || begin.kind + 1 != r.kind || !begin.object || r.ts < begin.ts)
			return;
		auto addr = std::pair{r.tgid, uint64_t(begin.object)};
		auto e = event(source, r.ts, &r);
		const auto action = lock_action(begin.kind);
		if (action == LS_INIT && !r.value) {
			data.locks.erase(addr);
			if (!begin.value) {
				if (data.locks.size() >= max_entries) {
					miss(source, "lock_capacity");
					return;
				}
				data.locks.try_emplace(addr, Lock{r.ts, operation(begin), family(begin.kind)});
				thread.generation = r.ts;
			}
		}
		auto it = data.locks.find(addr);
		Lock* lock = it != data.locks.end() && it->second.generation == thread.generation &&
		                             it->second.family == family(begin.kind)
		                     ? &it->second
		                     : nullptr;
		if (lock && !r.value &&
		    ((action == LS_LOCK && lock->owner.tid && !lock->unlocking) ||
		     (action == LS_UNLOCK && lock->owner != key))) {
			// Multiple concurrent readers or an unseen acquisition invalidate exclusive ownership.
			data.locks.erase(it);
			lock = nullptr;
		}
		resource(e, "lock", lock ? lock->identity : operation(begin), lock ? lock->generation : 0);
		lock_mode(e, begin.kind);
		if (action == LS_INIT || action == LS_DESTROY) {
			if (r.value || !lock)
				return;
			auto* life = e.mutable_lifecycle();
			*life->mutable_resource() = e.resources(0);
			life->set_action(action == LS_INIT ? v1::ResourceLifecycle::CREATE
			                                   : v1::ResourceLifecycle::DESTROY);
			if (action == LS_DESTROY)
				data.locks.erase(it);
			send(source, std::move(e));
			return;
		}
		if (lock && action == LS_LOCK && !r.value) {
			// The waiter may return on another CPU before the unlock uretprobe.
			if (lock->unlocking) {
				if (lock->handoff.ts) {
					miss(source, "ambiguous_mutex_handoff");
					return;
				}
				lock->handoff = begin;
				lock->handoff_end = r.ts;
				return;
			}
			return acquire(begin, r.ts, *lock);
		}
		auto* sync = e.mutable_synchronization();
		sync->set_action(action == LS_LOCK ? v1::Synchronization::ACQUIRE : v1::Synchronization::RELEASE);
		sync->set_outcome(r.value ? v1::ERROR : v1::SATISFIED);
		if (action == LS_UNLOCK && lock && lock->owner == key && lock->unlocking == begin.ts) {
			lock->unlocking = 0;
			if (r.value) {
				if (lock->handoff.ts)
					miss(source, "failed_unlock_handoff");
			} else {
				lock->token = operation(begin);
				lock->release = begin.ts;
				lock->owner = {};
				sync->set_matched_operation(lock->token);
				stamp(e.mutable_stamp(), begin.ts);
				send(source, std::move(e));
				if (lock->handoff.ts) {
					auto handoff = std::exchange(lock->handoff, {});
					acquire(handoff, lock->handoff_end, *lock);
				}
				return;
			}
		}
		send(source, std::move(e));
	}

	void discard_calls(Thread& thread) {
		for (const auto& call : thread.services) {
			if (call.kind == LS_BIO_WAIT)
				data.bios.erase(call.object);
		}
		data.pending -= thread.services.size();
		thread.services.clear();
	}

	void service(const linux_record& r, Thread& thread, SourceId source) {
		auto& stack = thread.services;
		const bool entering = r.kind == LS_FAULT || r.kind == LS_RECLAIM || r.kind == LS_NUMA ||
		                      r.kind == LS_MEMCG || r.kind == LS_COMPACT || r.kind == LS_BIO_WAIT ||
		                      r.kind == LS_TCP_WAIT || r.kind == LS_COND_TIMED || r.kind == LS_COND_WAIT ||
		                      r.kind == LS_COND_SIGNAL || r.kind == LS_COND_BROADCAST;
		if (entering) {
			if (stack.size() >= 16 || data.pending >= max_entries) {
				miss(source, "service_nesting_or_capacity");
				return;
			}
			if (r.kind == LS_BIO_WAIT && (!r.object || !data.bios.emplace(r.object, Bio{r}).second)) {
				miss(source, "ambiguous_bio");
				return;
			}
			if ((r.kind == LS_COND_WAIT || r.kind == LS_COND_TIMED) && r.sequence)
				data.locks.erase({r.tgid, r.sequence});
			stack.push_back(r);
			++data.pending;
			return;
		}
		if (stack.empty())
			return;
		auto begin = stack.back();
		if (begin.kind + 1 != r.kind) {
			discard_calls(thread);
			miss(source, "unpaired_service");
			return;
		}
		stack.pop_back();
		--data.pending;
		if (begin.kind == LS_RECLAIM &&
		    std::ranges::any_of(stack, [](const auto& item) { return item.kind == LS_RECLAIM; }))
			return;
		auto e = event(source, begin.ts, &begin);
		if (begin.kind == LS_BIO_WAIT) {
			auto entry = data.bios.extract(begin.object);
			if (entry.empty())
				return;
			auto& state = entry.mapped();
			resource(e, "bio", operation(begin), begin.ts);
			if (!state.merged && state.completed && state.completed <= r.ts)
				resource(e, "bio_completed", operation(begin), state.completed);
			wait(e, operation(begin), r.ts, r.value ? v1::ERROR : v1::SATISFIED);
		} else {
			service_interval(e, begin, r);
		}
		send(source, std::move(e));
	}

	void interrupt(const linux_record& r) {
		auto it = data.interrupts.find(r.cpu);
		if (r.kind == LS_IRQ || r.kind == LS_SOFTIRQ) {
			if (data.pending >= max_entries || (it != data.interrupts.end() && it->second.size() >= 16)) {
				miss(irq, "interrupt_nesting_or_capacity");
				return;
			}
			data.interrupts[r.cpu].push_back(r);
			++data.pending;
			return;
		}
		if (it == data.interrupts.end())
			return;
		auto begin = it->second.back();
		it->second.pop_back();
		--data.pending;
		if (it->second.empty())
			data.interrupts.erase(it);
		if (begin.kind + 1 != r.kind || begin.object != r.object || begin.ts > r.ts) {
			miss(irq, "interrupt_mismatch");
			return;
		}
		auto e = event(irq, begin.ts);
		resource(e, begin.kind == LS_IRQ ? "irq" : "softirq", std::format("{}:{}", r.cpu, r.object), begin.ts);
		resource(e, "cpu", std::to_string(r.cpu));
		execution(e, v1::RESOURCE_SERVICE, r.ts);
		send(irq, std::move(e));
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
			requests.emplace(key, Request{r, r.value, r.ts});
			return;
		}
		if (it == requests.end())
			return;
		auto& [begin, remaining, last] = it->second;
		if (r.kind == LS_REQUEUE || r.ts < last || r.value < 0 || r.value > remaining) {
			requests.erase(it);
			miss(block, "request_requeued_or_incomplete");
			return;
		}
		last = r.ts;
		remaining -= r.value;
		if (remaining)
			return;
		auto e = event(block, begin.ts);
		resource(e, "block_request", std::format("{}:{}", r.cpu, begin.ts), begin.ts);
		resource(e, "block_bytes", std::to_string(begin.value));
		auto bio = data.bios.find(begin.sequence);
		if (bio != data.bios.end() && !bio->second.merged && bio->second.begin.ts <= begin.ts)
			resource(e, "bio", operation(bio->second.begin), bio->second.begin.ts);
		execution(e, v1::RESOURCE_SERVICE, r.ts);
		requests.erase(it);
		send(block, std::move(e));
	}

	void throttle_event(const linux_record& r) {
		if (r.kind == LS_THROTTLE) {
			if (!data.queues.throttle(r))
				miss(quota_id, "ambiguous_or_full_throttle_table");
			return;
		}
		auto e = event(quota_id, r.ts);
		if (data.queues.unthrottle(r, e))
			send(quota_id, std::move(e));
	}

	void consume(const linux_record& r) {
		if (r.kind < LS_IN || r.kind >= LS_KIND_LIMIT || !r.ts) {
			miss(sched, "invalid_linux_record");
			return;
		}
		auto source = source_id(r.kind);
		if (!admitted(source, r.ts))
			return;
		if (source == irq)
			return interrupt(r);
		if (r.kind == LS_BIO_DONE || r.kind == LS_BIO_MERGE) {
			auto it = data.bios.find(r.object);
			if (it != data.bios.end()) {
				if (r.kind == LS_BIO_MERGE || it->second.completed || r.ts < it->second.begin.ts ||
				    r.value)
					it->second.merged = true;
				else
					it->second.completed = r.ts;
			}
			return;
		}
		if (r.kind == LS_TCP_RETRANSMIT) {
			if (!r.object)
				return;
			auto e = event(tcp, r.ts);
			socket_info(e, r);
			resource(e, "tcp_retransmit", std::to_string(r.object), r.ts);
			execution(e, v1::RESOURCE_SERVICE, r.ts);
			send(tcp, std::move(e));
			return;
		}
		if (source == block)
			return block_event(r);
		if (source == quota_id)
			return throttle_event(r);
		if (r.kind == LS_UVM_FAULT || r.kind == LS_UVM_FAULT_END)
			return uvm_fault_event(r);
		if (r.kind == LS_URING_COMPLETE)
			return uring_complete_event(r);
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
			case detail:
				return schedule(r, key, thread);
			case futex:
				return futex_event(r, thread);
			case rwlock:
			case spinlock:
			case mutex:
				return lock_event(r, key, thread);
			case condvar:
			case reclaim:
			case fault:
			case compaction:
			case numa:
			case memcg:
			case bio:
			case tcp:
				return service(r, thread, source);
			case nvidia_rm:
				return paired_slot_event(r, thread.driver_ioctl, nvidia_rm, LS_NV_IOCTL);
			case uvm:
				return paired_slot_event(r, thread.driver_ioctl, uvm, LS_UVM_IOCTL);
			case klock:
				return paired_slot_event(r, thread.klock, klock, LS_KLOCK_WAIT);
			case pcache:
				if (r.kind == LS_WRITEBACK_WAIT) {
					auto e = event(pcache, r.ts, &r);
					writeback_event(e, r);
					send(pcache, std::move(e));
					return;
				}
				return paired_slot_event(r, thread.pcache, pcache, LS_PCACHE_WAIT);
			case uring:
				if (r.kind == LS_URING_SUBMIT) {
					if (data.uring_requests.size() >= max_entries) {
						miss(uring, "io_uring_request_capacity");
						return;
					}
					data.uring_requests[{r.object, r.sequence}] = r;
					return;
				}
				if (r.kind == LS_URING_WAIT && r.object) {
					thread.uring_ring = opaque_token(salt, r.tgid, r.object);
				}
				return;
			case net_io:
				if (r.kind == LS_TCP_SEND_WAIT || r.kind == LS_TCP_SEND_END)
					return paired_slot_event(r, thread.tcp_send, net_io, LS_TCP_SEND_WAIT);
				return paired_slot_event(r, thread.epoll_call, net_io, LS_EPOLL_WAIT);
			case rdma_id:
				if (r.kind == LS_RDMA_CQ_WAIT || r.kind == LS_RDMA_CQ_END)
					return paired_slot_event(r, thread.rdma_call, rdma_id, LS_RDMA_CQ_WAIT);
				return paired_slot_event(r, thread.rdma_call, rdma_id, LS_RDMA_REG_MR);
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

void Decoder::membership(Membership membership) {
	state_->labels = std::move(membership);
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
