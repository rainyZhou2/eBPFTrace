#include "causality/rules.h"

#include <array>

namespace etrace::causality {
namespace {

using Check = bool (*)(const Window&, const v1::Event&, const v1::Event&, const v1::Identity&);

struct Rule {
	v1::Relation relation;
	const char* id;
	Check check;
};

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

bool sched_wake(const Window&, const v1::Event& a, const v1::Event& b, const v1::Identity& r) {
	return r.kind() == "thread" && has_resource(a, a.actor()) && has_resource(b, b.actor()) &&
	       key(a.actor()) == key(r) && key(b.actor()) == key(r) && a.has_transition() &&
	       a.transition().previous() == v1::BLOCKED && a.transition().next() == v1::RUNNABLE &&
	       matches_wait(b, v1::SCHED_WAKE) && a.transition().wait_id() == b.wait().wait_id() && within_wait(a, b);
}

bool sched_dispatch(const Window&, const v1::Event& a, const v1::Event& b, const v1::Identity& r) {
	return r.kind() == "thread" && key(a.actor()) == key(r) && key(b.actor()) == key(r) && stable(a.actor()) &&
	       stable(b.actor()) && a.has_transition() && b.has_transition() && a.transition().next() == v1::RUNNABLE &&
	       b.transition().previous() == v1::RUNNABLE && b.transition().next() == v1::RUNNING &&
	       !a.transition().runnable_id().empty() && a.transition().runnable_id() == b.transition().runnable_id();
}

bool successful(const v1::Event& event, v1::Synchronization::Action action) {
	return event.has_synchronization() && event.synchronization().action() == action &&
	       event.synchronization().outcome() == v1::SATISFIED;
}

bool lock_release(const Window&, const v1::Event& a, const v1::Event& b, const v1::Identity& r) {
	if (r.kind() != "lock" || !successful(a, v1::Synchronization::RELEASE) ||
	    a.synchronization().matched_operation().empty() || !stable(a.actor()) || !stable(b.actor())) {
		return false;
	}
	const auto& operation = a.synchronization().matched_operation();
	return (successful(b, v1::Synchronization::ACQUIRE) && operation == b.synchronization().matched_operation()) ||
	       (matches_wait(b, v1::LOCK_RELEASE) && operation == b.wait().wait_id() && within_wait(a, b));
}

bool stream_order(const Window&, const v1::Event& a, const v1::Event& b, const v1::Identity& r) {
	return r.kind() == "cuda_stream" && a.has_activity() && a.activity().has_end() && b.has_activity() &&
	       a.activity().has_stream_sequence() && b.activity().has_stream_sequence() &&
	       b.activity().stream_sequence() > a.activity().stream_sequence() &&
	       b.activity().stream_sequence() - a.activity().stream_sequence() == 1;
}

bool event_record(const Window&, const v1::Event& a, const v1::Event& b, const v1::Identity& r) {
	return r.kind() == "cuda_event_record" && successful(a, v1::Synchronization::CUDA_EVENT_COMPLETE) &&
	       (successful(b, v1::Synchronization::CUDA_EVENT_GATE) || matches_wait(b, v1::CUDA_EVENT_RECORD));
}

bool collective(const Window& window, const v1::Event& a, const v1::Event& b, const v1::Identity& r) {
	return window.collectives.binds(a, b, r);
}

bool rdma(const Window&, const v1::Event& a, const v1::Event& b, const v1::Identity& r) {
	return r.kind() == "rdma_wr" && a.has_rdma() && a.rdma().action() == v1::RdmaActivity::COMPLETION &&
	       a.rdma().outcome() == v1::SATISFIED &&
	       (matches_wait(b, v1::RDMA_COMPLETION) ||
	        (b.has_rdma() && b.rdma().action() == v1::RdmaActivity::WAITER_RESUME &&
	         b.rdma().outcome() == v1::SATISFIED));
}

constexpr std::array rules{
        Rule{v1::SCHED_WAKE, "R-SCHED-01/1", sched_wake},
        Rule{v1::SCHED_DISPATCH, "R-SCHED-02/1", sched_dispatch},
        Rule{v1::LOCK_RELEASE, "R-LOCK-01/1", lock_release},
        Rule{v1::CUDA_STREAM_ORDER, "R-CUDA-01/1", stream_order},
        Rule{v1::CUDA_EVENT_RECORD, "R-CUDA-02/1", event_record},
        Rule{v1::COLLECTIVE_PHASE, "R-NCCL-01/1", collective},
        Rule{v1::RDMA_COMPLETION, "R-RDMA-01/1", rdma},
};

bool check_time(const v1::Event& a, const v1::Event& b, v1::DependencyEdge& edge) {
	const auto& finish = dependency_time(a, true);
	const auto& begin = dependency_time(b, false);
	if ((a.has_activity() || a.has_execution() || a.has_wait()) && (!end(a) || !elapsed(start(a), *end(a)))) {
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

}  // namespace

v1::DependencyEdge evaluate(const Window& window, const v1::Event& dependent, const v1::Dependency& binding) {
	v1::DependencyEdge edge;
	*edge.mutable_prerequisite() = binding.prerequisite();
	*edge.mutable_dependent() = dependent.id();
	edge.set_relation(binding.relation());
	*edge.add_evidence_refs() = dependent.id();
	auto classify = [&](v1::EvidenceGrade grade, const char* reason) {
		edge.set_grade(grade);
		edge.set_reason(reason);
		if (grade == v1::CONFLICT) {
			edge.clear_separation();
		}
		return std::move(edge);
	};
	auto before = window.events.find(key(binding.prerequisite()));
	if (before == window.events.end()) {
		return classify(v1::UNKNOWN_EVIDENCE, "missing_prerequisite");
	}
	const auto& prerequisite = *before->second;
	*edge.add_evidence_refs() = prerequisite.id();
	if (key(prerequisite.id()) == key(dependent.id()) || !check_time(prerequisite, dependent, edge)) {
		return classify(v1::CONFLICT, "causal_order_conflict");
	}
	if (binding.relation() == v1::OBSERVED_ASSOCIATION) {
		edge.set_rule("R-ASSOCIATION-01/1");
		return classify(v1::OBSERVED, "association_only");
	}
	if (binding.relation() == v1::INFERRED_ASSOCIATION) {
		edge.set_rule("R-ASSOCIATION-02/1");
		return classify(v1::INFERRED, "association_only");
	}
	for (const auto& rule : rules) {
		if (rule.relation != binding.relation()) {
			continue;
		}
		edge.set_rule(rule.id);
		const auto& resource = binding.resource();
		if (window.gaps.contains(prerequisite.id().source_instance()) ||
		    window.gaps.contains(dependent.id().source_instance())) {
			return classify(v1::UNKNOWN_EVIDENCE, "coverage_gap");
		}
		if (!has_resource(prerequisite, resource) || !has_resource(dependent, resource) ||
		    !window.lifecycle_allows(prerequisite, resource) || !window.lifecycle_allows(dependent, resource)) {
			return classify(v1::UNKNOWN_EVIDENCE, "unverified_resource_lifetime");
		}
		if ((rule.relation != v1::COLLECTIVE_PHASE && prerequisite.host_id() != dependent.host_id()) ||
		    !rule.check(window, prerequisite, dependent, resource)) {
			return classify(v1::CONFLICT, "unsupported_dependency_binding");
		}
		return classify(v1::SEMANTIC, "");
	}
	return classify(v1::UNKNOWN_EVIDENCE, "unsupported_dependency_rule");
}

}  // namespace etrace::causality
