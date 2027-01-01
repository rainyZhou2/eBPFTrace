#include "causality/rules.h"

#include <algorithm>
#include <charconv>
#include <set>
#include <string>

#include "analysis/storage_io.h"
#include "analysis/transfer.h"

namespace etrace::causality {

const v1::Identity* local_resource(const v1::Event& event, std::string_view kind) {
	const v1::Identity* match = nullptr;
	for (const auto& id : event.resources()) {
		if (id.kind() != kind)
			continue;
		if (match || id.scope() != event.host_id())
			return nullptr;
		match = &id;
	}
	return match;
}

uint64_t peer_copy_bytes(const v1::Event& event, bool sending) {
	const auto* length = local_resource(event, sending ? "nccl_send_bytes" : "nccl_recv_bytes");
	if (!length || !stable(*length) || std::ranges::count_if(event.resources(), [](const auto& r) {
		                                   return r.kind() == "nccl_send_bytes" ||
		                                          r.kind() == "nccl_recv_bytes";
	                                   }) != 1)
		return 0;
	const auto& value = length->opaque_id();
	uint64_t moved = 0;
	auto parsed = std::from_chars(value.data(), value.data() + value.size(), moved);
	if (parsed.ec != std::errc{} || parsed.ptr != value.data() + value.size())
		return 0;
	return moved;
}

LinuxObservation linux_observation(const v1::Event& event) {
	if (event.has_transition() && event.transition().reason() == "sched_migrate_task")
		return LinuxObservation::migration;
	if (event.execution().kind() != v1::RESOURCE_SERVICE)
		return LinuxObservation::none;
	for (const auto& id : event.resources()) {
		const auto& kind = id.kind();
		if (kind == "block_request")
			return LinuxObservation::block;
		if (kind == "tcp_retransmit")
			return LinuxObservation::retransmit;
		if (kind == "direct_reclaim" || kind == "memcg_reclaim" || kind == "compaction" ||
		    kind == "numa_fault" || kind == "page_cache_wait" || kind == "writeback_throttle")
			return LinuxObservation::memory;
		if (kind == "irq" || kind == "softirq")
			return LinuxObservation::interrupt;
		if (kind == "futex_wake" && local_resource(event, "futex_word"))
			return LinuxObservation::futex;
		if (kind == "kernel_lock_wait")
			return LinuxObservation::kernel_lock;
		if (kind == "io_uring_req")
			return LinuxObservation::io_uring;
		if (kind == "nvidia_rm_ioctl" || kind == "gpu_uvm_ioctl")
			return LinuxObservation::gpu_driver;
		if (kind == "gpu_uvm_fault")
			return LinuxObservation::gpu_uvm_fault;
	}
	return LinuxObservation::none;
}

namespace {

bool matches_wait(const v1::Event& event, v1::Relation relation) {
	return event.has_wait() && event.wait().has_end() && event.wait().outcome() == v1::SATISFIED &&
	       event.wait().completion_relation() == relation && !event.wait().wait_id().empty();
}

bool within_wait(const v1::Event& fact, const v1::Event& wait) {
	const auto* finish = end(wait);
	if (!finish || !elapsed(start(wait), *finish)) {
		return false;
	}
	if (comparable(fact, start(fact), wait, start(wait))) {
		return start(wait).raw_ns() <= start(fact).raw_ns() && start(fact).raw_ns() <= finish->raw_ns();
	}
	auto a = time_range(start(wait));
	auto b = time_range(start(fact));
	auto c = time_range(*finish);
	return a && b && c && a->latest <= b->earliest && b->latest <= c->earliest;
}

bool successful(const v1::Event& event, v1::Synchronization::Action action) {
	return event.has_synchronization() && event.synchronization().action() == action &&
	       event.synchronization().outcome() == v1::SATISFIED;
}

bool check_time(const v1::Event& a, const v1::Event& b, v1::DependencyEdge& edge) {
	if (edge.relation() == v1::CUDA_EVENT_RECORD && b.synchronization().has_stream_prefix() &&
	    b.synchronization().action() == v1::Synchronization::CUDA_EVENT_GATE) {
		return true;
	}
	// The device can start before the host API returns, and an NCCL collective
	// device kernel starts once all prior stream prerequisites have completed.
	const bool use_start =
	        edge.relation() == v1::CUDA_SUBMISSION ||
	        (edge.relation() == v1::CUDA_COLLECTIVE && a.activity().activity_kind() == "cuda_nccl_kernel");
	const auto& finish = use_start ? start(a) : dependency_time(a, true);
	const auto& begin = dependency_time(b, false);
	auto valid_interval = [](const v1::Event& e) {
		if (e.activity().activity_kind().ends_with("_error") || e.activity().activity_kind() == "cuda_sync") {
			return false;
		}
		return !(e.has_activity() || e.has_execution() || e.has_wait()) ||
		       (end(e) && elapsed(start(e), *end(e)));
	};
	if (!valid_interval(a) || !valid_interval(b)) {
		return false;
	}
	if (comparable(a, finish, b, begin)) {
		if (finish.raw_ns() > begin.raw_ns()) {
			return false;
		}
		auto time = begin.raw_ns() - finish.raw_ns();
		edge.mutable_separation()->set_lower_ns(time);
		edge.mutable_separation()->set_upper_ns(time);
	}
	auto af = time_range(finish);
	auto bb = time_range(begin);
	if (af && bb) {
		if (af->earliest > bb->latest) {
			return false;
		}
		if (!edge.has_separation()) {
			edge.mutable_separation()->set_lower_ns(
			        bb->earliest > af->latest ? distance(af->latest, bb->earliest) : 0);
			edge.mutable_separation()->set_upper_ns(distance(af->earliest, bb->latest));
		}
	}
	return true;
}

v1::DependencyEdge classify_edge(v1::DependencyEdge edge, v1::EvidenceGrade grade, std::string_view reason) {
	edge.set_grade(grade);
	edge.set_reason(std::string(reason));
	if (grade == v1::CONFLICT) {
		edge.clear_separation();
	}
	return edge;
}

bool verified_throttle(const Window& window, const v1::Event& quota, const v1::Event& queue,
                       const v1::Identity& resource) {
	const std::string_view name = resource.opaque_id();
	const auto delimiter = name.find(':');
	if (delimiter == std::string_view::npos || resource.scope() != quota.host_id() ||
	    resource.generation() != start(quota).raw_ns() || quota.host_id() != queue.host_id() ||
	    quota.execution().kind() != v1::RESOURCE_SERVICE || queue.execution().kind() != v1::CPU_RUNNABLE ||
	    !stable(queue.actor()) || !has_resource(quota, resource) || !has_resource(queue, resource) ||
	    !window.lifecycle_allows(quota, resource) || !window.lifecycle_allows(queue, resource) ||
	    window.gaps.contains(quota.id().source_instance()) || window.gaps.contains(queue.id().source_instance()) ||
	    !end(quota) || !end(queue) || !elapsed(start(quota), *end(quota)) || !elapsed(start(queue), *end(queue)) ||
	    !comparable(quota, start(quota), queue, start(queue)) ||
	    std::max(start(quota).raw_ns(), start(queue).raw_ns()) >= end(quota)->raw_ns() ||
	    end(quota)->raw_ns() > end(queue)->raw_ns())
		return false;
	const auto member = [](const v1::Event& event, std::string_view kind, std::string_view label) {
		return std::ranges::any_of(event.resources(), [&](const auto& r) {
			return r.kind() == kind && r.opaque_id() == label && r.scope() == event.host_id();
		});
	};
	const auto group = name.substr(0, delimiter);
	const auto cpu = name.substr(delimiter + 1);
	return member(quota, "cpu", cpu) && member(queue, "cpu", cpu) && member(quota, "cgroup_cpu", group) &&
	       (member(queue, "cgroup_cpu", group) || member(queue, "cgroup_ancestor", group));
}

bool positive_bytes(const v1::Event& request) {
	const auto* bytes = local_resource(request, "block_bytes");
	if (!bytes)
		return false;
	const auto& value = bytes->opaque_id();
	uint32_t count = 0;
	const auto [ptr, status] = std::from_chars(value.data(), value.data() + value.size(), count);
	return status == std::errc{} && ptr == value.data() + value.size() && count > 0;
}

bool verified_bio(const Window& window, const v1::Event& request, const v1::Event& wait, const v1::Identity& bio) {
	const auto* block = local_resource(request, "block_request");
	const auto* completed = local_resource(wait, "bio_completed");
	if (!block || !stable(*block) || !window.lifecycle_allows(request, *block) || !completed ||
	    !stable(*completed) || completed->opaque_id() != bio.opaque_id() ||
	    !window.lifecycle_allows(wait, *completed) || start(request).raw_ns() < start(wait).raw_ns() ||
	    start(request).raw_ns() >= end(request)->raw_ns() || end(request)->raw_ns() > completed->generation() ||
	    completed->generation() > end(wait)->raw_ns())
		return false;
	if (!wait.has_wait())
		return wait.execution().kind() == v1::RESOURCE_SERVICE && !local_resource(wait, "block_request");
	return wait.wait().outcome() == v1::SATISFIED && wait.wait().mode() == v1::OPAQUE &&
	       wait.wait().wait_id() == bio.opaque_id() && bio.generation() == start(wait).raw_ns() &&
	       block->generation() == start(request).raw_ns() && positive_bytes(request) &&
	       wait.actor().kind() == "thread" && stable(wait.actor()) && wait.actor().scope() == wait.host_id() &&
	       window.lifecycle_allows(wait, wait.actor());
}

v1::DependencyEdge linux_overlap(const Window& window, const v1::Event& fact, const v1::Event& context,
                                 const v1::Identity& resource, LinuxObservation type, v1::DependencyEdge edge) {
	auto unknown = [&](std::string_view reason) {
		return classify_edge(std::move(edge), v1::UNKNOWN_EVIDENCE, reason);
	};
	auto observed = [&](const char* rule, std::string_view reason) {
		edge.set_rule(rule);
		return classify_edge(std::move(edge), v1::OBSERVED, reason);
	};
	if (window.gaps.contains(fact.id().source_instance()) || window.gaps.contains(context.id().source_instance()))
		return unknown("coverage_gap");
	if (!window.contains_interval(fact) || !window.contains_interval(context))
		return unknown("unverified_window_membership");
	if (!end(context) || !elapsed(start(context), *end(context)).value_or(0) ||
	    !comparable(fact, start(fact), context, start(context)) || start(fact).domain() != "monotonic" ||
	    (type != LinuxObservation::migration && (!end(fact) || !elapsed(start(fact), *end(fact)))))
		return unknown("unverified_overlap_clock");
	const auto& kind = resource.kind();
	const bool actor = kind == "thread";
	const auto* a = actor ? &fact.actor() : local_resource(fact, kind);
	const auto* b = actor ? &context.actor() : local_resource(context, kind);
	if (key(fact.id()) == key(context.id()) || !a || !b || key(*a) != key(resource) || key(*b) != key(resource) ||
	    (kind != "cpu" && (!stable(*a) || !stable(*b) || !stable(resource))) ||
	    resource.scope() != fact.host_id() || !window.lifecycle_allows(fact, resource) ||
	    !window.lifecycle_allows(context, resource))
		return unknown("unverified_resource_lifetime");
	const auto begin = start(fact).raw_ns();
	const auto finish = dependency_time(fact, true).raw_ns();
	const auto left = start(context).raw_ns();
	const auto right = end(context)->raw_ns();
	if (type == LinuxObservation::block && kind == "bio") {
		if (window.externally_sliced)
			return unknown("incomplete_bio_index");
		if (!window.unique_bio_pair(key(resource)))
			return unknown("ambiguous_bio_binding");
		if (!verified_bio(window, fact, context, resource))
			return unknown("missing_io_wait");
		return observed("R-BIO-01/1", "verified_bio_overlap");
	}
	if (type == LinuxObservation::retransmit && kind == "socket_cookie" && context.has_wait() && begin == finish &&
	    left <= begin && begin < right) {
		const auto* marker = local_resource(fact, "tcp_retransmit");
		if (marker && stable(*marker) && marker->opaque_id() == resource.opaque_id()) {
			if (local_resource(context, "tcp_wait_data") || local_resource(context, "epoll_ready_socket"))
				return observed("R-TCP-01/1", "socket_retransmit_overlap");
			if (local_resource(context, "tcp_send_wait"))
				return observed("R-TCP-02/1", "tcp_send_retransmit_overlap");
		}
	}
	if (type == LinuxObservation::memory && actor && context.execution().kind() == v1::RESOURCE_SERVICE &&
	    local_resource(context, "page_fault") && left <= begin && finish <= right) {
		if (local_resource(fact, "page_cache_wait") || local_resource(fact, "writeback_throttle"))
			return observed("R-VM-02/1", "nested_page_cache_or_writeback");
		if (begin < finish)
			return observed("R-VM-01/1", "nested_memory_service");
	}
	if (type == LinuxObservation::futex && kind == "futex_word" && context.has_wait() &&
	    context.wait().outcome() == v1::SATISFIED && key(fact.actor()) != key(context.actor()) && begin <= finish &&
	    left <= finish && begin <= right) {
		return observed("R-FUTEX-01/1", "verified_futex_word_wake");
	}
	if (type == LinuxObservation::kernel_lock && begin < finish &&
	    std::max(left, begin) < std::min(right, finish)) {
		if (kind == "mmap_lock" && (local_resource(context, "page_fault") || context.has_wait()))
			return observed("R-LOCK-KERN-01/1", "mmap_lock_contention_overlap");
		if (actor && (local_resource(context, "page_fault") || context.has_wait()))
			return observed("R-LOCK-KERN-01/1", "kernel_lock_contention_overlap");
	}
	if (type == LinuxObservation::io_uring && kind == "io_uring_ring" && context.has_wait() &&
	    context.wait().outcome() == v1::SATISFIED && begin < finish && finish >= left && finish <= right) {
		return observed("R-URING-01/1", "verified_io_uring_completion");
	}
	if (type == LinuxObservation::gpu_driver && actor && begin < finish &&
	    std::max(left, begin) < std::min(right, finish) &&
	    (context.has_wait() || context.activity().activity_kind().starts_with("cuda"))) {
		if (local_resource(fact, "nvidia_rm_ioctl"))
			return observed("R-GPU-RM-01/1", "nvidia_rm_ioctl_overlap");
		if (local_resource(fact, "gpu_uvm_ioctl"))
			return observed("R-GPU-UVM-01/1", "gpu_uvm_ioctl_overlap");
	}
	if (type == LinuxObservation::gpu_uvm_fault && kind == "gpu_uvm_domain" && begin < finish &&
	    std::max(left, begin) < std::min(right, finish) &&
	    (context.has_wait() || local_resource(context, "gpu_uvm_ioctl") ||
	     context.activity().activity_kind().starts_with("cuda"))) {
		return observed("R-GPU-UVM-01/1", "gpu_uvm_fault_overlap");
	}
	if (context.execution().kind() == v1::CPU_RUNNABLE && stable(context.actor()) &&
	    context.actor().kind() == "thread" && context.actor().scope() == context.host_id() &&
	    window.lifecycle_allows(context, context.actor())) {
		if (type == LinuxObservation::migration && actor && fact.transition().has_cpu() &&
		    fact.transition().previous() == v1::RUNNABLE && fact.transition().next() == v1::RUNNABLE &&
		    left <= begin && begin < right)
			return observed("R-SCHED-04/1", "runnable_migration");
		if (type == LinuxObservation::interrupt && kind == "cpu" &&
		    std::max(left, begin) < std::min(right, finish)) {
			const auto* interrupt = local_resource(fact, "irq");
			if (!interrupt)
				interrupt = local_resource(fact, "softirq");
			if (interrupt && stable(*interrupt) &&
			    interrupt->opaque_id().starts_with(resource.opaque_id() + ":"))
				return observed("R-IRQ-01/1", "runnable_irq_overlap");
		}
	}
	return unknown("unverified_resource_overlap");
}

using PredicateFn = bool (*)(const ResourceView&, const v1::Event&, const v1::Event&, const v1::Identity&);

class PredicateRule final : public ICorrelationRule {
public:
	PredicateRule(v1::Relation relation, std::string id, PredicateFn fn, bool cross_host = false)
	    : relation_(relation), id_(std::move(id)), fn_(fn), cross_host_(cross_host) {}

	std::string_view id() const noexcept override { return id_; }
	v1::Relation relation() const noexcept override { return relation_; }

	Status evaluate(const v1::Event& dependent, const v1::Dependency& binding, const ResourceView& view,
	                IEdgeSink& sink) const override {
		v1::DependencyEdge edge;
		*edge.mutable_prerequisite() = binding.prerequisite();
		*edge.mutable_dependent() = dependent.id();
		edge.set_relation(binding.relation());
		*edge.add_evidence_refs() = dependent.id();
		edge.set_rule(id_);

		const auto* before = view.find_event(key(binding.prerequisite()));
		if (!before) {
			sink.accept(classify_edge(std::move(edge), v1::UNKNOWN_EVIDENCE, "missing_prerequisite"));
			return Status::Ok();
		}
		const auto& prerequisite = *before;
		*edge.add_evidence_refs() = prerequisite.id();

		if (key(prerequisite.id()) == key(dependent.id()) || !check_time(prerequisite, dependent, edge)) {
			sink.accept(classify_edge(std::move(edge), v1::CONFLICT, "causal_order_conflict"));
			return Status::Ok();
		}

		const auto& resource = binding.resource();
		const auto* win = dynamic_cast<const Window*>(&view);
		if (win && (win->gaps.contains(prerequisite.id().source_instance()) ||
		            win->gaps.contains(dependent.id().source_instance()))) {
			sink.accept(classify_edge(std::move(edge), v1::UNKNOWN_EVIDENCE, "coverage_gap"));
			return Status::Ok();
		}
		const bool wait_resource =
		        stable(resource) && std::ranges::any_of(dependent.wait().prerequisites(), [&](const auto& r) {
			        return stable(r) && key(r) == key(resource);
		        });
		if (!has_resource(prerequisite, resource) || !(wait_resource || has_resource(dependent, resource)) ||
		    !view.lifecycle_allows(prerequisite, resource) || !view.lifecycle_allows(dependent, resource)) {
			sink.accept(
			        classify_edge(std::move(edge), v1::UNKNOWN_EVIDENCE, "unverified_resource_lifetime"));
			return Status::Ok();
		}
		if ((!cross_host_ && prerequisite.host_id() != dependent.host_id()) ||
		    !fn_(view, prerequisite, dependent, resource)) {
			sink.accept(classify_edge(std::move(edge), v1::CONFLICT, "unsupported_dependency_binding"));
			return Status::Ok();
		}
		if (relation_ == v1::CUDA_EVENT_RECORD && dependent.synchronization().has_stream_prefix()) {
			sink.accept(classify_edge(std::move(edge), v1::OBSERVED, "async_gate_enqueue"));
			return Status::Ok();
		}
		if (relation_ == v1::THREAD_ORDER &&
		    !comparable(prerequisite, dependency_time(prerequisite, true), dependent, start(dependent))) {
			auto a = time_range(dependency_time(prerequisite, true));
			auto b = time_range(start(dependent));
			if (!a || !b || a->latest > b->earliest) {
				sink.accept(classify_edge(std::move(edge), v1::OBSERVED, "uncertain_thread_order"));
				return Status::Ok();
			}
		}
		sink.accept(classify_edge(std::move(edge), v1::SEMANTIC, ""));
		return Status::Ok();
	}

private:
	v1::Relation relation_;
	std::string id_;
	PredicateFn fn_;
	bool cross_host_;
};

bool same_runtime(const v1::Event& a, const v1::Event& b) {
	if (!a.has_execution_scope() && !b.has_execution_scope())
		return true;
	return same_process(a.execution_scope(), b.execution_scope());
}

bool sched_wake(const ResourceView&, const v1::Event& a, const v1::Event& b, const v1::Identity& r) {
	return same_runtime(a, b) && r.kind() == "thread" && has_resource(a, a.actor()) && has_resource(b, b.actor()) &&
	       key(a.actor()) == key(r) && key(b.actor()) == key(r) && a.has_transition() &&
	       a.transition().previous() == v1::BLOCKED && a.transition().next() == v1::RUNNABLE &&
	       matches_wait(b, v1::SCHED_WAKE) && a.transition().wait_id() == b.wait().wait_id() && within_wait(a, b);
}

bool sched_dispatch(const ResourceView&, const v1::Event& a, const v1::Event& b, const v1::Identity& r) {
	return same_runtime(a, b) && r.kind() == "thread" && key(a.actor()) == key(r) && key(b.actor()) == key(r) &&
	       stable(a.actor()) && stable(b.actor()) && a.has_transition() && b.has_transition() &&
	       a.transition().next() == v1::RUNNABLE && b.transition().previous() == v1::RUNNABLE &&
	       b.transition().next() == v1::RUNNING && !a.transition().runnable_id().empty() &&
	       a.transition().runnable_id() == b.transition().runnable_id();
}

bool lock_release(const ResourceView&, const v1::Event& a, const v1::Event& b, const v1::Identity& r) {
	if (!same_runtime(a, b) || r.kind() != "lock" || !successful(a, v1::Synchronization::RELEASE) ||
	    a.synchronization().matched_operation().empty() || !stable(a.actor()) || !stable(b.actor())) {
		return false;
	}
	const auto& operation = a.synchronization().matched_operation();
	return (successful(b, v1::Synchronization::ACQUIRE) && operation == b.synchronization().matched_operation()) ||
	       (matches_wait(b, v1::LOCK_RELEASE) && operation == b.wait().wait_id() && within_wait(a, b));
}

bool stream_order(const ResourceView&, const v1::Event& a, const v1::Event& b, const v1::Identity& r) {
	const auto& x = a.execution_scope();
	const auto& y = b.execution_scope();
	if (!same_runtime(a, b) || (x.has_context() && y.has_context() && key(x.context()) != key(y.context())) ||
	    (x.has_device() && y.has_device() && key(x.device()) != key(y.device())) || r.kind() != "cuda_stream" ||
	    !a.activity().has_end() || !a.activity().has_stream_sequence() ||
	    a.activity().activity_kind() == "cuda_api") {
		return false;
	}
	if (successful(b, v1::Synchronization::CUDA_EVENT_COMPLETE)) {
		return b.synchronization().has_stream_prefix() &&
		       b.synchronization().stream_prefix() == a.activity().stream_sequence();
	}
	return b.activity().has_stream_sequence() && b.activity().activity_kind() != "cuda_api" &&
	       b.activity().stream_sequence() > a.activity().stream_sequence() &&
	       b.activity().stream_sequence() - a.activity().stream_sequence() == 1;
}

bool event_record(const ResourceView&, const v1::Event& a, const v1::Event& b, const v1::Identity& r) {
	return same_runtime(a, b) && r.kind() == "cuda_event_record" &&
	       successful(a, v1::Synchronization::CUDA_EVENT_COMPLETE) &&
	       (successful(b, v1::Synchronization::CUDA_EVENT_GATE) ||
	        (matches_wait(b, v1::CUDA_EVENT_RECORD) && within_wait(a, b)));
}

bool collective(const ResourceView& view, const v1::Event& a, const v1::Event& b, const v1::Identity& r) {
	return view.collective_binds(a, b, r);
}

bool rdma(const ResourceView&, const v1::Event& a, const v1::Event& b, const v1::Identity& r) {
	return r.kind() == "rdma_wr" && a.has_rdma() && a.rdma().action() == v1::RdmaActivity::COMPLETION &&
	       a.rdma().outcome() == v1::SATISFIED &&
	       ((matches_wait(b, v1::RDMA_COMPLETION) && within_wait(a, b)) ||
	        (b.has_rdma() && b.rdma().action() == v1::RdmaActivity::WAITER_RESUME &&
	         b.rdma().outcome() == v1::SATISFIED));
}

bool rdma_post(const ResourceView&, const v1::Event& a, const v1::Event& b, const v1::Identity& r) {
	return r.kind() == "rdma_wr" && a.rdma().action() == v1::RdmaActivity::POST &&
	       b.rdma().action() == v1::RdmaActivity::COMPLETION && a.rdma().outcome() == v1::SATISFIED &&
	       b.rdma().outcome() == v1::SATISFIED;
}

bool cpu_slice(const v1::Event& e) {
	return e.execution().kind() == v1::CPU_EXECUTION || e.execution().kind() == v1::CPU_RUNNABLE;
}

bool thread_order(const ResourceView&, const v1::Event& a, const v1::Event& b, const v1::Identity& r) {
	if (!same_runtime(a, b) || r.kind() != "thread" || !stable(a.actor()) || !stable(b.actor()) ||
	    key(a.actor()) != key(r) || key(b.actor()) != key(r)) {
		return false;
	}
	const bool dispatched = a.transition().previous() == v1::RUNNABLE && a.transition().next() == v1::RUNNING;
	const bool resumed = a.has_wait() && a.wait().outcome() == v1::SATISFIED && a.wait().mode() != v1::OPAQUE;
	return (dispatched || resumed || cpu_slice(a) || successful(a, v1::Synchronization::ACQUIRE)) &&
	       (cpu_slice(b) || b.activity().activity_kind() == "cuda_api" ||
	        b.collective().phase() == v1::HOST_ARRIVAL);
}

bool cuda_submission(const ResourceView&, const v1::Event& a, const v1::Event& b, const v1::Identity& r) {
	return same_runtime(a, b) && r.kind() == "cuda_command" && a.activity().activity_kind() == "cuda_api" &&
	       b.has_activity() && b.activity().activity_kind() != "cuda_api" &&
	       (!a.activity().correlation_id() || !b.activity().correlation_id() ||
	        a.activity().correlation_id() == b.activity().correlation_id());
}

bool matches_collective_device(const v1::Event& work, const v1::CollectiveActivity& phase) {
	const v1::Identity* card = nullptr;
	const v1::Identity* partition = nullptr;
	for (const auto& resource : work.resources()) {
		if (resource.kind() != "gpu" && resource.kind() != "gpu_partition")
			continue;
		auto& binding = resource.kind() == "gpu" ? card : partition;
		if (binding || !stable(resource) || resource.scope() != work.host_id())
			return false;
		binding = &resource;
	}
	const auto* device = partition ? partition : card;
	if (!device)
		return !phase.has_device() && !work.has_execution_scope();
	return stable(phase.device()) && key(*device) == key(phase.device());
}

bool cuda_collective(const ResourceView&, const v1::Event& a, const v1::Event& b, const v1::Identity& r) {
	return same_runtime(a, b) && r.kind() == "cuda_external" && a.has_activity() &&
	       a.activity().activity_kind() != "cuda_api" && matches_collective_device(a, b.collective()) &&
	       b.collective().phase() == v1::DEVICE_READY && b.collective().outcome() != v1::ERROR &&
	       b.collective().outcome() != v1::CANCELLED && b.collective().outcome() != v1::TIMED_OUT;
}

bool peer_copy_service(const ResourceView& view, const v1::Event& done, const v1::Identity& scope) {
	const auto& c = done.collective();
	const bool send = c.role() == v1::CollectiveActivity::SEND;
	const auto records = view.events_for_resource(key(scope));
	if (records.size() < 2 || records.size() > 65 || done.provider() != "etrace-nccl" ||
	    done.contract_revision() != 1 || !done.has_execution_scope() || c.phase() != v1::DEVICE_COMPLETE ||
	    c.outcome() != v1::SATISFIED || c.has_progress_service() || !c.progress_services().empty() ||
	    !stable(c.device()) || !c.sequence_namespace().starts_with("nccl_v5:p2p:") || !c.has_peer_rank() ||
	    c.peer_rank() == c.rank() || c.operation().direction() != (send ? "send" : "recv") ||
	    c.phase_origin() != "nccl_proxy_callback" || c.operation().name() != (send ? "Send" : "Recv") ||
	    (!send && c.role() != v1::CollectiveActivity::RECV) || !local_resource(done, "nccl_copy_scope") ||
	    !c.bytes())
		return false;
	const v1::Identity* endpoint = nullptr;
	std::set<uint64_t> commands;
	uint64_t bytes = 0;
	const auto* window = dynamic_cast<const Window*>(&view);
	for (const auto* operation : records) {
		if (window && !window->scan_candidates())
			return false;
		if (operation == &done)
			continue;
		const auto& activity = operation->activity();
		const auto* peer = local_resource(*operation, "peer_gpu");
		const auto* part = local_resource(*operation, "peer_gpu_partition");
		if (bool(peer) == bool(part))
			return false;
		if (!peer)
			peer = part;
		if (!stable(*peer) || peer->opaque_id() == c.device().opaque_id() ||
		    !local_resource(*operation, "nccl_copy_scope") || (endpoint && key(*peer) != key(*endpoint)) ||
		    operation->provider() != "etrace-cupti" || operation->host_id() != done.host_id() ||
		    !same_runtime(*operation, done) || !has_resource(*operation, c.device()) ||
		    key(operation->execution_scope().device()) != key(c.device()) ||
		    !stable(operation->execution_scope().context()) || !stable(operation->execution_scope().stream()) ||
		    activity.activity_kind() != "communication_progress" || !activity.predecessors_complete() ||
		    !activity.has_stream_sequence() || !activity.correlation_id() ||
		    !commands.insert(activity.correlation_id()).second ||
		    !elapsed(operation->stamp(), activity.end()).value_or(0))
			return false;
		endpoint = peer;
		const auto moved = peer_copy_bytes(*operation, send);
		if (!moved || moved > c.bytes() - bytes)
			return false;
		bytes += moved;
	}
	return bytes == c.bytes();
}

bool execution_order(const ResourceView& view, const v1::Event& a, const v1::Event& b, const v1::Identity& r) {
	if (r.kind() == "cuda_external")
		return checkpoint_gpu_binding(view, a, b, r);
	if (r.kind() == "nccl_copy_scope")
		return a.has_activity() && peer_copy_service(view, b, r);
	if (r.kind() == "communication_progress") {
		const auto& c = b.collective();
		const auto count = static_cast<size_t>(c.progress_services_size()) + c.has_progress_service();
		const auto referenced = [&](const auto& id) { return key(a.id()) == key(id); };
		return (c.phase() == v1::DEVICE_COMPLETE || c.phase() == v1::TRANSFER) &&
		       c.outcome() == v1::SATISFIED && stable(c.device()) && count && count <= 64 &&
		       (c.has_progress_service()
		                ? count == 1 && referenced(c.progress_service())
		                : count >= 2 && std::ranges::any_of(c.progress_services(), referenced)) &&
		       a.execution().kind() == v1::RESOURCE_SERVICE && a.execution().predecessors_complete() &&
		       elapsed(a.stamp(), a.execution().end()).value_or(0) > 0 && a.provider() == b.provider() &&
		       a.id().source_instance() == b.id().source_instance() && r.generation() == c.membership_epoch() &&
		       r.scope() == a.host_id() && has_resource(a, c.device()) && local_resource(a, r.kind()) &&
		       local_resource(b, r.kind()) && view.events_for_resource(key(r)).size() == count + 1;
	}
	return r.kind() == "execution_fence" && (a.has_execution() || a.has_activity()) &&
	       (b.has_execution() || b.has_activity() ||
	        (matches_wait(b, v1::EXECUTION_ORDER) && b.wait().has_replay_gate() &&
	         std::ranges::any_of(b.wait().replay_gate().candidates(),
	                             [&](const auto& ref) { return key(a.id()) == key(ref); })));
}

struct VectorEdgeSink final : public IEdgeSink {
	v1::DependencyEdge out;
	bool accepted = false;
	bool accept(v1::DependencyEdge edge) override {
		out = std::move(edge);
		accepted = true;
		return true;
	}
};

}  // namespace

ProxyCompletionCheck check_proxy_completion(const Window& window, const v1::Event& ready, const v1::Event& done) {
	const auto& c = done.collective();
	const auto& device = c.device();
	const auto& op = c.operation().name();
	if (window.incomplete_index || window.incomplete_candidates ||
	    (op != "AllReduce" && op != "AllGather" && op != "ReduceScatter") ||
	    c.sequence_namespace() != "nccl_v5:" + op || c.phase() != v1::DEVICE_COMPLETE ||
	    c.outcome() != v1::SATISFIED || !stable(device) || device.scope() != done.host_id() ||
	    ready.id().source_instance() != done.id().source_instance() || ready.id().sequence() >= done.id().sequence() ||
	    !comparable(ready, ready.stamp(), done, done.stamp()) || !same_runtime(ready, done))
		return {};
	for (const auto* phase : {&ready, &done}) {
		const auto& activity = phase->collective();
		if (phase->provider() != "etrace-nccl" || phase->contract_revision() != 1 ||
		    phase->stamp().domain() != "unix_proxy" || activity.phase_origin() != "nccl_proxy_callback" ||
		    activity.rank_space() != v1::RANK_LOCAL || activity.rank() != c.rank() ||
		    Collectives::key(activity) != Collectives::key(c) || !stable(activity.device()) ||
		    key(activity.device()) != key(device) || !window.lifecycle_allows(*phase, device) ||
		    (phase->has_execution_scope() && key(phase->execution_scope().device()) != key(device)))
			return {};
	}
	const auto* token = local_resource(ready, "cuda_external");
	if (!token || !stable(*token) || token->generation() != 1 || !window.lifecycle_allows(ready, *token))
		return {};
	const auto& text = token->opaque_id();
	uint64_t value = 0;
	const auto parsed = std::from_chars(text.data(), text.data() + text.size(), value);
	if (!value || text.front() == '0' || parsed.ec != std::errc{} || parsed.ptr != text.data() + text.size())
		return {};
	const auto pair = window.events_for_resource(key(*token));
	if (pair.size() != 2 || !window.scan_candidates(2))
		return {};
	const auto* kernel = pair[0] == &ready ? pair[1] : pair[0];
	const auto* linked = local_resource(*kernel, "cuda_external");
	if (!linked || !stable(*linked) || key(*linked) != key(*token) || kernel->host_id() != ready.host_id() ||
	    kernel->provider() != "etrace-cupti" || kernel->activity().activity_kind() != "cuda_nccl_kernel" ||
	    (kernel->has_execution_scope() && key(kernel->execution_scope().device()) != key(device)) ||
	    !cuda_collective(window, *kernel, ready, *token) || !window.lifecycle_allows(*kernel, *token) ||
	    !window.lifecycle_allows(*kernel, device) || window.gaps.contains(kernel->id().source_instance()) ||
	    !window.contains_interval(*kernel) || kernel->stamp().domain() != "unix" ||
	    !elapsed(kernel->stamp(), kernel->activity().end()).value_or(0))
		return {};

	// A channel callback can precede the last GPU threads. Overlap at launch only permits a
	// contradiction check, never a positive wait or completion proof without sealed coverage.
	const auto launch = time_range(kernel->stamp());
	const auto stop = time_range(kernel->activity().end());
	const auto start = time_range(ready.stamp());
	const auto finish = time_range(done.stamp());
	if (!launch || !stop || !start || !finish || launch->earliest > start->latest ||
	    launch->latest < start->earliest || launch->earliest > stop->latest || stop->latest < finish->earliest)
		return {};
	if (stop->earliest <= finish->latest)
		return {.overlaps = true};
	return {.early_kernel = launch->latest < stop->earliest ? kernel : nullptr};
}

void RuleRegistry::register_rule(std::unique_ptr<ICorrelationRule> rule) {
	if (rule) {
		auto rel = rule->relation();
		rules_.insert_or_assign(rel, std::move(rule));
	}
}

const ICorrelationRule* RuleRegistry::find(v1::Relation relation) const {
	auto it = rules_.find(relation);
	return it == rules_.end() ? nullptr : it->second.get();
}

std::vector<const ICorrelationRule*> RuleRegistry::all() const {
	std::vector<const ICorrelationRule*> out;
	out.reserve(rules_.size());
	for (const auto& [_, r] : rules_) {
		out.push_back(r.get());
	}
	return out;
}

void RuleRegistry::generate_candidates(const Window& window, const v1::Event& dependent, IEdgeSink& sink,
                                       size_t max_per_resource) const {
	std::set<EventKey> explicit_prereqs;
	for (const auto& dep : dependent.dependencies()) {
		explicit_prereqs.insert(key(dep.prerequisite()));
	}
	const auto dep_key = key(dependent.id());
	for (const auto& res : dependent.resources()) {
		if (!valid(res)) {
			continue;
		}
		size_t emitted = 0;
		for (const auto* candidate : window.events_for_resource(key(res))) {
			if (emitted >= max_per_resource) {
				break;
			}
			if (!window.scan_candidates())
				return;
			const auto cand_key = key(candidate->id());
			if (cand_key == dep_key || explicit_prereqs.contains(cand_key)) {
				continue;
			}
			v1::DependencyEdge edge;
			*edge.mutable_prerequisite() = candidate->id();
			*edge.mutable_dependent() = dependent.id();
			*edge.add_evidence_refs() = dependent.id();
			*edge.add_evidence_refs() = candidate->id();
			if (!check_time(*candidate, dependent, edge)) {
				continue;
			}
			const bool same_host = candidate->host_id() == dependent.host_id();
			const bool lifecycle_ok =
			        window.lifecycle_allows(*candidate, res) && window.lifecycle_allows(dependent, res);
			if (!same_host || !lifecycle_ok) {
				continue;
			}
			edge.set_relation(stable(res) ? v1::OBSERVED_ASSOCIATION : v1::INFERRED_ASSOCIATION);
			edge.set_grade(stable(res) ? v1::OBSERVED : v1::INFERRED);
			edge.set_rule(stable(res) ? "R-CANDIDATE-OBS/1" : "R-CANDIDATE-INF/1");
			edge.set_reason("resource_scoped_candidate");
			if (!sink.accept(std::move(edge))) {
				return;
			}
			++emitted;
		}
	}
}

const RuleRegistry& default_rule_registry() {
	static const RuleRegistry registry = [] {
		RuleRegistry r;
		r.register_rule(std::make_unique<PredicateRule>(v1::SCHED_WAKE, "R-SCHED-01/1", sched_wake, false));
		r.register_rule(
		        std::make_unique<PredicateRule>(v1::SCHED_DISPATCH, "R-SCHED-02/1", sched_dispatch, false));
		r.register_rule(std::make_unique<PredicateRule>(v1::LOCK_RELEASE, "R-LOCK-01/1", lock_release, false));
		r.register_rule(
		        std::make_unique<PredicateRule>(v1::CUDA_STREAM_ORDER, "R-CUDA-01/1", stream_order, false));
		r.register_rule(
		        std::make_unique<PredicateRule>(v1::CUDA_EVENT_RECORD, "R-CUDA-02/1", event_record, false));
		r.register_rule(std::make_unique<PredicateRule>(v1::COLLECTIVE_PHASE, "R-NCCL-01/1", collective, true));
		r.register_rule(std::make_unique<PredicateRule>(v1::RDMA_COMPLETION, "R-RDMA-01/2", rdma));
		r.register_rule(std::make_unique<PredicateRule>(v1::RELATION_STORAGE_REQUEST, "R-STORAGE-01/1",
		                                                storage_binding, true));
		r.register_rule(std::make_unique<PredicateRule>(v1::RELATION_COMPLETION_ACK, "R-STORAGE-02/1",
		                                                storage_binding, true));
		r.register_rule(std::make_unique<PredicateRule>(v1::RELATION_WORKLOAD_CONSUME, "R-STORAGE-03/1",
		                                                storage_binding, true));
		r.register_rule(std::make_unique<PredicateRule>(v1::RELATION_TRANSFER_PAIR, "R-REMOTE-01/1",
		                                                transfer_binding, true));
		r.register_rule(std::make_unique<PredicateRule>(v1::RDMA_POST, "R-RDMA-02/1", rdma_post));
		r.register_rule(std::make_unique<PredicateRule>(v1::THREAD_ORDER, "R-SCHED-03/1", thread_order));
		r.register_rule(std::make_unique<PredicateRule>(v1::CUDA_SUBMISSION, "R-CUDA-03/1", cuda_submission));
		r.register_rule(std::make_unique<PredicateRule>(v1::CUDA_COLLECTIVE, "R-CUDA-04/1", cuda_collective));
		r.register_rule(std::make_unique<PredicateRule>(v1::EXECUTION_ORDER, "R-EXEC-01/1", execution_order));
		return r;
	}();
	return registry;
}

v1::DependencyEdge evaluate(const Window& window, const v1::Event& dependent, const v1::Dependency& binding) {
	v1::DependencyEdge edge;
	*edge.mutable_prerequisite() = binding.prerequisite();
	*edge.mutable_dependent() = dependent.id();
	edge.set_relation(binding.relation());
	*edge.add_evidence_refs() = dependent.id();

	const auto* before = window.find_event(key(binding.prerequisite()));
	if (!before) {
		return classify_edge(std::move(edge), v1::UNKNOWN_EVIDENCE, "missing_prerequisite");
	}
	const auto& prerequisite = *before;
	*edge.add_evidence_refs() = prerequisite.id();
	if (binding.relation() == v1::OBSERVED_ASSOCIATION) {
		const auto type = linux_observation(prerequisite);
		const auto& rkind = binding.resource().kind();
		if (type != LinuxObservation::none || rkind == "bio" || rkind == "socket_cookie" ||
		    rkind == "futex_word" || rkind == "io_uring_ring" || rkind == "mmap_lock" ||
		    rkind == "gpu_uvm_domain")
			return linux_overlap(window, prerequisite, dependent, binding.resource(), type,
			                     std::move(edge));
	}
	if (binding.relation() == v1::OBSERVED_ASSOCIATION && binding.resource().kind() == "cfs_rq_throttle") {
		edge.set_rule("R-QUOTA-02/1");
		if (verified_throttle(window, prerequisite, dependent, binding.resource()))
			return classify_edge(std::move(edge), v1::OBSERVED, "verified_cfs_rq_overlap");
		return classify_edge(std::move(edge), v1::UNKNOWN_EVIDENCE, "unverified_cfs_rq_overlap");
	}
	if (binding.relation() == v1::INFERRED_ASSOCIATION && binding.resource().kind() == "cgroup_cpu" &&
	    prerequisite.host_id() == dependent.host_id() && prerequisite.execution().kind() == v1::RESOURCE_SERVICE &&
	    dependent.execution().kind() == v1::CPU_RUNNABLE) {
		edge.set_rule("R-QUOTA-01/1");
		return classify_edge(std::move(edge), v1::INFERRED, "quota_activity_only");
	}
	if (key(prerequisite.id()) == key(dependent.id()) || !check_time(prerequisite, dependent, edge)) {
		return classify_edge(std::move(edge), v1::CONFLICT, "causal_order_conflict");
	}
	if (binding.has_via_gate()) {
		edge.set_rule("R-CUDA-05/1");
		const auto* gate = window.find_event(key(binding.via_gate()));
		if (!gate) {
			return classify_edge(std::move(edge), v1::UNKNOWN_EVIDENCE, "missing_cuda_gate");
		}
		*edge.add_evidence_refs() = gate->id();
		const auto& stream = gate->actor();
		const auto& record = binding.resource();
		v1::DependencyEdge gate_time;
		if (binding.relation() != v1::CUDA_EVENT_RECORD || stream.kind() != "cuda_stream" ||
		    !gate->synchronization().has_stream_prefix() || !dependent.activity().has_stream_sequence() ||
		    dependent.activity().stream_sequence() == 0 ||
		    gate->synchronization().stream_prefix() != dependent.activity().stream_sequence() - 1 ||
		    gate->host_id() != dependent.host_id() || prerequisite.host_id() != dependent.host_id() ||
		    !event_record(window, prerequisite, *gate, record) || !check_time(*gate, dependent, gate_time)) {
			return classify_edge(std::move(edge), v1::CONFLICT, "unsupported_cuda_gate");
		}
		if (!has_resource(prerequisite, record) || !has_resource(*gate, record) ||
		    !has_resource(dependent, stream) || !window.lifecycle_allows(prerequisite, record) ||
		    !window.lifecycle_allows(*gate, record) || !window.lifecycle_allows(*gate, stream) ||
		    !window.lifecycle_allows(dependent, stream) || window.gaps.contains(gate->id().source_instance()) ||
		    window.gaps.contains(prerequisite.id().source_instance()) ||
		    window.gaps.contains(dependent.id().source_instance())) {
			return classify_edge(std::move(edge), v1::UNKNOWN_EVIDENCE, "unverified_cuda_gate");
		}
		return classify_edge(std::move(edge), v1::SEMANTIC, "");
	}
	if (binding.relation() == v1::OBSERVED_ASSOCIATION) {
		edge.set_rule("R-ASSOCIATION-01/1");
		return classify_edge(std::move(edge), v1::OBSERVED, "association_only");
	}
	if (binding.relation() == v1::INFERRED_ASSOCIATION) {
		edge.set_rule("R-ASSOCIATION-02/1");
		return classify_edge(std::move(edge), v1::INFERRED, "association_only");
	}
	if (const auto* rule = default_rule_registry().find(binding.relation())) {
		VectorEdgeSink sink;
		(void)rule->evaluate(dependent, binding, window, sink);
		if (sink.accepted) {
			if (sink.out.grade() == v1::SEMANTIC && binding.resource().kind() == "operation_bridge") {
				for (const auto* endpoint : {&prerequisite, &dependent}) {
					const auto* snapshot = window.memberships.find(endpoint->collective());
					if (!snapshot)
						return classify_edge(std::move(edge), v1::UNKNOWN_EVIDENCE,
						                     "missing_membership_chunk");
					for (const auto& [_, chunk] : snapshot->chunks)
						*sink.out.add_evidence_refs() = chunk->id();
				}
			}
			return std::move(sink.out);
		}
	}
	return classify_edge(std::move(edge), v1::UNKNOWN_EVIDENCE, "unsupported_dependency_rule");
}

}  // namespace etrace::causality
