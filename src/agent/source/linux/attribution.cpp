#include "agent/source/linux/attribution.h"

#include <linux/futex.h>

#include <algorithm>
#include <cerrno>
#include <format>

namespace etrace::agent::linux_source {
namespace v1 = causality::v1;
namespace {
void stamp(v1::ClockStamp* out, uint64_t ns) {
	out->set_domain("monotonic");
	out->set_raw_ns(ns);
}

v1::Outcome outcome(int64_t result) {
	if (result >= 0)
		return v1::SATISFIED;
	if (result == -ETIMEDOUT)
		return v1::TIMED_OUT;
	if (result == -EINTR || result == -512 || result == -516)
		return v1::CANCELLED;
	return v1::ERROR;
}

const char* fault_result(uint32_t flags) {
	// vm_fault_t is a bitmask. RETRY may be combined with MAJOR.
	if (flags & (1U | 2U | 16U | 32U | 64U))
		return "error";
	if (flags & 1024U)
		return "retry";
	if (flags & 2048U)
		return "fallback";
	if (flags & ~(4U | 256U | 512U | 4096U | 8192U | 16384U))
		return "unknown";
	return flags & 4U ? "major" : "minor";
}

void throttle_identity(v1::Event& e, uint64_t group, uint32_t cpu, uint64_t begin) {
	resource(e, "cfs_rq_throttle", std::format("{}:{}", group, cpu), begin);
}
}  // namespace

void resource(v1::Event& event, std::string_view kind, const std::string& label, uint64_t gen) {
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

void wait(v1::Event& e, const std::string& id, uint64_t end, v1::Outcome result, v1::Relation relation) {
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

void futex_call(v1::Event& e, const linux_record& begin, const linux_record& end) {
	const int op = static_cast<int>(begin.value) & FUTEX_CMD_MASK;
	const bool vector = begin.flags & LS_FUTEX_WAITV;
	const auto id = operation(begin);
	if (!vector)
		resource(e, begin.value & FUTEX_PRIVATE_FLAG ? "private_futex" : "shared_futex", id);
	const char* name = "unknown";
	bool blocking = false;
	if (vector) {
		name = "waitv";
		blocking = true;
	} else {
		switch (op) {
			case FUTEX_WAIT:
				name = "wait";
				blocking = true;
				break;
			case FUTEX_WAIT_BITSET:
				name = "wait_bitset";
				blocking = true;
				break;
			case FUTEX_LOCK_PI:
				name = "lock_pi";
				blocking = true;
				break;
			case FUTEX_LOCK_PI2:
				name = "lock_pi2";
				blocking = true;
				break;
			case FUTEX_WAIT_REQUEUE_PI:
				name = "wait_requeue_pi";
				blocking = true;
				break;
			case FUTEX_UNLOCK_PI:
				name = "unlock_pi";
				break;
			case FUTEX_TRYLOCK_PI:
				name = "trylock_pi";
				break;
			case FUTEX_WAKE:
				name = "wake";
				break;
			case FUTEX_WAKE_BITSET:
				name = "wake_bitset";
				break;
			case FUTEX_WAKE_OP:
				name = "wake_op";
				break;
			case FUTEX_REQUEUE:
				name = "requeue";
				break;
			case FUTEX_CMP_REQUEUE:
				name = "cmp_requeue";
				break;
			case FUTEX_CMP_REQUEUE_PI:
				name = "cmp_requeue_pi";
				break;
		}
	}
	resource(e, "futex_operation", name);
	if (blocking) {
		wait(e, id, end.ts, outcome(end.value));
	} else {
		resource(e, op == FUTEX_WAKE || op == FUTEX_WAKE_BITSET ? "futex_wake" : "futex_result",
		         std::format("{}:{}", op, end.value));
		execution(e, v1::RESOURCE_SERVICE, end.ts);
	}
}

void socket_info(v1::Event& e, const linux_record& r) {
	if (r.object)
		resource(e, "socket_cookie", std::to_string(r.object), r.object);
	if (r.value > 0)
		resource(e, "tcp_srtt_us", std::to_string(r.value));
}

void service_interval(v1::Event& e, const linux_record& begin, const linux_record& end) {
	auto id = operation(begin);
	const char* kind;
	switch (begin.kind) {
		case LS_RECLAIM:
			kind = "direct_reclaim";
			break;
		case LS_FAULT:
			kind = "page_fault";
			resource(e, "fault_result", fault_result(end.value));
			break;
		case LS_COMPACT:
			kind = "compaction";
			break;
		case LS_MEMCG:
			kind = "memcg_reclaim";
			break;
		case LS_NUMA:
			kind = "numa_fault";
			resource(e, "numa_cpu_node", std::to_string(begin.value));
			break;
		case LS_TCP_WAIT:
			socket_info(e, begin);
			resource(e, "tcp_wait_data", id, begin.ts);
			wait(e, id, end.ts, end.value ? outcome(end.value) : v1::OUTCOME_UNSPECIFIED);
			return;
		case LS_COND_TIMED:
		case LS_COND_WAIT:
			resource(e, "condvar_wait", id);
			wait(e, id, end.ts, end.value < 0 ? v1::ERROR : outcome(-end.value));
			return;
		case LS_COND_SIGNAL:
		case LS_COND_BROADCAST:
			resource(e, begin.kind == LS_COND_SIGNAL ? "condvar_signal" : "condvar_broadcast", id);
			resource(e, "pthread_result", std::to_string(end.value));
			execution(e, v1::RESOURCE_SERVICE, end.ts);
			return;
		default:
			return;
	}
	resource(e, kind, id, begin.ts);
	if (begin.cgroup)
		resource(e, "cgroup_memory", std::to_string(begin.cgroup));
	execution(e, v1::RESOURCE_SERVICE, end.ts);
}

bool Runqueues::throttle(const linux_record& begin) {
	if (!begin.cgroup || !begin.ts)
		return false;
	auto key = std::pair{begin.cpu, uint64_t(begin.cgroup)};
	if (queues_.size() >= max_entries && !queues_.contains(key))
		return false;
	auto& entry = queues_[key];
	if (entry.began && (!entry.ended || entry.ended > begin.ts))
		return false;
	entry = {begin.ts, 0, begin.cgroup_generation, bool(begin.flags & LS_THROTTLED)};
	return true;
}

bool Runqueues::unthrottle(const linux_record& end, v1::Event& e) {
	auto it = queues_.find({end.cpu, end.cgroup});
	if (it == queues_.end() || it->second.ended || end.ts <= it->second.began)
		return false;
	auto& entry = it->second;
	entry.ended = end.ts;
	entry.observed = entry.observed && (end.flags & LS_THROTTLED) && entry.generation &&
	                 entry.generation == end.cgroup_generation;
	stamp(e.mutable_stamp(), entry.began);
	resource(e, "cgroup_cpu", std::to_string(end.cgroup));
	resource(e, "cfs_rq_candidate", std::to_string(end.cpu));
	resource(e, "cpu", std::to_string(end.cpu));
	if (entry.observed)
		throttle_identity(e, end.cgroup, end.cpu, entry.began);
	execution(e, v1::RESOURCE_SERVICE, end.ts);
	return true;
}

void Runqueues::describe(const linux_record& begin, const linux_record& end, v1::Event& e) const {
	if (begin.flags & LS_PRIORITY)
		resource(e, "sched_priority", std::to_string(begin.priority));
	// Under per-task throttling only a switch into limbo is quota delay; any
	// other runnable interval stayed queued and pickable during a throttle.
	const bool task_model = begin.flags & LS_TASK_THROTTLE_MODEL;
	const bool limbo = begin.kind == LS_PREEMPT && (begin.flags & LS_TASK_THROTTLED);
	if (task_model)
		resource(e, "throttle_limbo", limbo ? "yes" : "no");
	constexpr uint32_t required = LS_PLACED | LS_DETAIL;
	if ((begin.flags & end.flags & required) != required || begin.queue_cpu != end.cpu || end.queue_cpu != end.cpu)
		return;
	resource(e, "cpu", std::to_string(end.cpu));
	if (begin.kind == LS_PREEMPT && begin.sequence && end.sequence > begin.sequence &&
	    end.sequence - begin.sequence == 1 && begin.object && begin.peer_start && begin.object == end.object &&
	    begin.peer_start == end.peer_start) {
		resource(e, "cpu_competitor", std::format("{}:{}", begin.object >> 32, uint32_t(begin.object)),
		         begin.peer_start);
		resource(e, "competitor_priority", std::to_string(begin.peer_priority));
	}
	if (!(begin.flags & end.flags & LS_HIERARCHY) || !begin.cgroup || begin.cgroup != end.cgroup ||
	    !begin.cgroup_generation || begin.cgroup_generation != end.cgroup_generation)
		return;
	auto include = [&](uint64_t cg, uint64_t generation) {
		if (task_model && !limbo)
			return;
		auto it = queues_.find({end.cpu, cg});
		if (it == queues_.end())
			return;
		const auto& q = it->second;
		if (q.observed && generation == q.generation && q.ended > begin.ts && q.ended <= end.ts &&
		    q.began < end.ts)
			throttle_identity(e, cg, end.cpu, q.began);
	};
	include(begin.cgroup, begin.cgroup_generation);
	for (unsigned i = 0; i < LS_MAX_ANCESTORS && begin.ancestors[i]; ++i) {
		if (begin.ancestors[i] != end.ancestors[i] || !begin.ancestor_generations[i] ||
		    begin.ancestor_generations[i] != end.ancestor_generations[i])
			break;
		resource(e, "cgroup_ancestor", std::to_string(begin.ancestors[i]));
		include(begin.ancestors[i], begin.ancestor_generations[i]);
	}
}
}  // namespace etrace::agent::linux_source
