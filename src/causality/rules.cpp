#include "causality/rules.h"

#include <set>
#include <string>

namespace etrace::causality {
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

v1::DependencyEdge classify_edge(v1::DependencyEdge edge, v1::EvidenceGrade grade, std::string_view reason) {
	edge.set_grade(grade);
	edge.set_reason(std::string(reason));
	if (grade == v1::CONFLICT) {
		edge.clear_separation();
	}
	return edge;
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
		if (!has_resource(prerequisite, resource) || !has_resource(dependent, resource) ||
		    !view.lifecycle_allows(prerequisite, resource) || !view.lifecycle_allows(dependent, resource)) {
			sink.accept(classify_edge(std::move(edge), v1::UNKNOWN_EVIDENCE, "unverified_resource_lifetime"));
			return Status::Ok();
		}
		if ((!cross_host_ && prerequisite.host_id() != dependent.host_id()) ||
		    !fn_(view, prerequisite, dependent, resource)) {
			sink.accept(classify_edge(std::move(edge), v1::CONFLICT, "unsupported_dependency_binding"));
			return Status::Ok();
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

bool sched_wake(const ResourceView&, const v1::Event& a, const v1::Event& b, const v1::Identity& r) {
	return r.kind() == "thread" && has_resource(a, a.actor()) && has_resource(b, b.actor()) &&
	       key(a.actor()) == key(r) && key(b.actor()) == key(r) && a.has_transition() &&
	       a.transition().previous() == v1::BLOCKED && a.transition().next() == v1::RUNNABLE &&
	       matches_wait(b, v1::SCHED_WAKE) && a.transition().wait_id() == b.wait().wait_id() && within_wait(a, b);
}

bool sched_dispatch(const ResourceView&, const v1::Event& a, const v1::Event& b, const v1::Identity& r) {
	return r.kind() == "thread" && key(a.actor()) == key(r) && key(b.actor()) == key(r) && stable(a.actor()) &&
	       stable(b.actor()) && a.has_transition() && b.has_transition() && a.transition().next() == v1::RUNNABLE &&
	       b.transition().previous() == v1::RUNNABLE && b.transition().next() == v1::RUNNING &&
	       !a.transition().runnable_id().empty() && a.transition().runnable_id() == b.transition().runnable_id();
}

bool lock_release(const ResourceView&, const v1::Event& a, const v1::Event& b, const v1::Identity& r) {
	if (r.kind() != "lock" || !successful(a, v1::Synchronization::RELEASE) ||
	    a.synchronization().matched_operation().empty() || !stable(a.actor()) || !stable(b.actor())) {
		return false;
	}
	const auto& operation = a.synchronization().matched_operation();
	return (successful(b, v1::Synchronization::ACQUIRE) && operation == b.synchronization().matched_operation()) ||
	       (matches_wait(b, v1::LOCK_RELEASE) && operation == b.wait().wait_id() && within_wait(a, b));
}

bool stream_order(const ResourceView&, const v1::Event& a, const v1::Event& b, const v1::Identity& r) {
	return r.kind() == "cuda_stream" && a.has_activity() && a.activity().has_end() && b.has_activity() &&
	       a.activity().has_stream_sequence() && b.activity().has_stream_sequence() &&
	       b.activity().stream_sequence() > a.activity().stream_sequence() &&
	       b.activity().stream_sequence() - a.activity().stream_sequence() == 1;
}

bool event_record(const ResourceView&, const v1::Event& a, const v1::Event& b, const v1::Identity& r) {
	return r.kind() == "cuda_event_record" && successful(a, v1::Synchronization::CUDA_EVENT_COMPLETE) &&
	       (successful(b, v1::Synchronization::CUDA_EVENT_GATE) || matches_wait(b, v1::CUDA_EVENT_RECORD));
}

bool collective(const ResourceView& view, const v1::Event& a, const v1::Event& b, const v1::Identity& r) {
	return view.collective_binds(a, b, r);
}

bool rdma(const ResourceView&, const v1::Event& a, const v1::Event& b, const v1::Identity& r) {
	return r.kind() == "rdma_wr" && a.has_rdma() && a.rdma().action() == v1::RdmaActivity::COMPLETION &&
	       a.rdma().outcome() == v1::SATISFIED &&
	       (matches_wait(b, v1::RDMA_COMPLETION) ||
	        (b.has_rdma() && b.rdma().action() == v1::RdmaActivity::WAITER_RESUME &&
	         b.rdma().outcome() == v1::SATISFIED));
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
			const bool lifecycle_ok = window.lifecycle_allows(*candidate, res) &&
			                          window.lifecycle_allows(dependent, res);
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
	static const RuleRegistry* registry = [] {
		auto* r = new RuleRegistry();
		r->register_rule(std::make_unique<PredicateRule>(v1::SCHED_WAKE, "R-SCHED-01/1", sched_wake, false));
		r->register_rule(
		        std::make_unique<PredicateRule>(v1::SCHED_DISPATCH, "R-SCHED-02/1", sched_dispatch, false));
		r->register_rule(std::make_unique<PredicateRule>(v1::LOCK_RELEASE, "R-LOCK-01/1", lock_release, false));
		r->register_rule(
		        std::make_unique<PredicateRule>(v1::CUDA_STREAM_ORDER, "R-CUDA-01/1", stream_order, false));
		r->register_rule(
		        std::make_unique<PredicateRule>(v1::CUDA_EVENT_RECORD, "R-CUDA-02/1", event_record, false));
		r->register_rule(std::make_unique<PredicateRule>(v1::COLLECTIVE_PHASE, "R-NCCL-01/1", collective, true));
		r->register_rule(std::make_unique<PredicateRule>(v1::RDMA_COMPLETION, "R-RDMA-01/1", rdma, true));
		return r;
	}();
	return *registry;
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
	if (key(prerequisite.id()) == key(dependent.id()) || !check_time(prerequisite, dependent, edge)) {
		return classify_edge(std::move(edge), v1::CONFLICT, "causal_order_conflict");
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
			return std::move(sink.out);
		}
	}
	return classify_edge(std::move(edge), v1::UNKNOWN_EVIDENCE, "unsupported_dependency_rule");
}

}  // namespace etrace::causality
