#include "causality/workload_graph.h"
#include <algorithm>
#include <set>
#include "platform/digest.h"

namespace etrace::causality::detail {
namespace {
bool valid_anchor(const v1::Event& e) {
	if (e.has_execution())
		return e.execution().predecessors_complete();
	if (e.has_activity())
		return e.activity().predecessors_complete() && !e.activity().activity_kind().ends_with("_error");
	if (e.has_collective())
		return e.collective().phase() == v1::DEVICE_COMPLETE && e.collective().outcome() == v1::SATISFIED;
	if (e.has_storage_io())
		return e.storage_io().phase() == v1::StorageIO::CONSUME && e.storage_io().outcome() == v1::SATISFIED &&
		       e.storage_io().joined();
	if (e.has_transfer_segment())
		return e.transfer_segment().stage() == v1::TransferSegment::REMOTE_CONSUME &&
		       e.transfer_segment().outcome() == v1::SATISFIED;
	return e.has_wait() && e.wait().outcome() == v1::SATISFIED;
}

bool compatible_boundary(const v1::Event& workload, const v1::Event& anchor) {
	const auto& bound = workload.execution_scope();
	const auto& actual = anchor.execution_scope();
	if (!bound.has_stream() && !bound.has_context() && !actual.has_stream() && !actual.has_context()) {
		if (bound.has_device() || actual.has_device())
			return same_process(bound, actual) && key(bound.device()) == key(actual.device());
		if (anchor.provider() == "etrace-cupti" &&
		    (workload.has_execution_scope() || anchor.has_execution_scope()))
			return same_process(bound, actual);
		return true;
	}
	return same_process(bound, actual) && bound.has_device() && bound.has_context() && bound.has_stream() &&
	       key(bound.device()) == key(actual.device()) && key(bound.context()) == key(actual.context()) &&
	       key(bound.stream()) == key(actual.stream());
}

bool member_set(const v1::WorkloadPhase& w) {
	std::string ranks = "[";
	for (uint32_t rank = 0; rank < w.world_size(); ++rank) {
		if (rank)
			ranks += ',';
		ranks += std::to_string(rank);
	}
	return sha256_hex(ranks + "]") == w.rank_set_digest();
}

bool ordered(const v1::Event& a, const v1::ClockStamp& x, const v1::Event& b, const v1::ClockStamp& y) {
	if (comparable(a, x, b, y))
		return x.raw_ns() <= y.raw_ns();
	const auto first = time_range(x), second = time_range(y);
	return first && second && first->latest <= second->earliest;
}

bool training_dependency(const v1::Event& parent, const v1::Event& child) {
	const auto& p = parent.workload_phase();
	const auto& w = child.workload_phase();
	if (p.parallel_group() != w.parallel_group() || p.parallel_mode() != w.parallel_mode() ||
	    p.world_size() != w.world_size() || p.phase() == "STEP" || p.step_contract() != w.step_contract() ||
	    p.branch() != w.branch() || (w.step_contract() == "ALL" && p.rank_set_digest() != w.rank_set_digest()))
		return false;
	const bool local =
	        parent.id().source_instance() == child.id().source_instance() && parent.host_id() == child.host_id();
	if ((p.rank() == w.rank()) != local ||
	    (!local && parent.id().source_instance() == child.id().source_instance()) ||
	    (local && (p.pipeline_stage() != w.pipeline_stage() || p.rank_set_digest() != w.rank_set_digest())))
		return false;
	if (w.phase() == "CHECKPOINT_WAIT" || w.phase() == "CHECKPOINT_CONTENTION")
		return p.phase() == "CHECKPOINT_WRITE" && p.global_step() <= w.global_step() &&
		       p.checkpoint_id() == w.checkpoint_id() &&
		       (w.phase() == "CHECKPOINT_WAIT" ||
		        (p.resource_id() == w.resource_id() && ordered(parent, parent.stamp(), child, child.stamp()) &&
		         ordered(child, child.stamp(), parent, p.end())));
	if (p.global_step() != w.global_step() || p.phase() == "CHECKPOINT_WRITE")
		return false;
	if (w.phase() == "PIPELINE_BUBBLE" || (!local && w.parallel_mode() == "PP")) {
		const bool forward = p.phase() == "FORWARD" && w.pipeline_stage() > 0 &&
		                     p.pipeline_stage() == w.pipeline_stage() - 1;
		const bool backward = p.phase() == "BACKWARD" && p.pipeline_stage() > 0 &&
		                      w.pipeline_stage() == p.pipeline_stage() - 1;
		return !local && w.parallel_mode() == "PP" && p.microbatch() == w.microbatch() &&
		       p.pipeline_stage() < w.world_size() && w.pipeline_stage() < w.world_size() &&
		       ((forward && w.phase() == "FORWARD") || (backward && w.phase() == "BACKWARD") ||
		        ((forward || backward) && w.phase() == "PIPELINE_BUBBLE" &&
		         ordered(child, child.stamp(), parent, p.end())));
	}
	if (p.pipeline_stage() != w.pipeline_stage())
		return false;
	if (w.phase() == "MOE_EXPERT")
		return w.parallel_mode() == "MOE" && p.phase() == "MOE_ROUTE" && p.microbatch() == w.microbatch() &&
		       p.expert_id() == w.expert_id() && p.routed_tokens() == w.routed_tokens();
	if (w.phase() == "MOE_COMBINE")
		return w.parallel_mode() == "MOE" && p.phase() == "MOE_EXPERT" && p.microbatch() == w.microbatch();
	if (!local)
		return false;
	if (w.phase() == "GRADIENT_ACCUMULATION")
		return p.phase() == "BACKWARD" && p.microbatch() <= w.microbatch();
	if (w.phase() == "OPTIMIZER")
		return p.phase() == "BACKWARD" ? p.microbatch() <= w.microbatch()
		                               : (p.phase() == "COLLECTIVE" || p.phase() == "GRADIENT_ACCUMULATION") &&
		                                         p.microbatch() == w.microbatch();
	if (w.phase() == "CHECKPOINT_WRITE")
		return p.phase() == "CHECKPOINT_START" && p.checkpoint_id() == w.checkpoint_id() &&
		       p.microbatch() == w.microbatch();
	if (p.phase() == "PIPELINE_BUBBLE")
		return (w.phase() == "FORWARD" || w.phase() == "BACKWARD") && p.microbatch() == w.microbatch();
	return p.microbatch() == w.microbatch() || w.phase() == "STEP" || p.microbatch() < w.microbatch();
}
}  // namespace

WorkloadIndex::TrainingRun WorkloadIndex::training_run(const v1::WorkloadPhase& w) {
	return {w.run_key(), w.parallel_group(), w.engine_version(), w.engine_epoch(), w.attempt()};
}

WorkloadIndex::Step WorkloadIndex::step_key(const v1::WorkloadPhase& w) {
	return {training_run(w), w.global_step(), w.microbatch()};
}

const v1::Event* WorkloadIndex::operation(const v1::WorkloadPhase& w, Text id) const {
	auto it = operations_.find(
	        {w.workload_kind(), w.run_key(), w.engine_version(), w.engine_epoch(), w.attempt(), id});
	return it != operations_.end() ? it->second : nullptr;
}

bool WorkloadIndex::unique_contribution(const v1::Event& parent, const v1::Event& owner) const {
	const auto& p = parent.workload_phase();
	const auto& w = owner.workload_phase();
	if (p.phase() == "CHECKPOINT_WRITE") {
		auto it = writes_.find({training_run(p), p.rank(), p.checkpoint_id()});
		return it != writes_.end() && it->second == 1;
	}
	if (w.phase() == "MOE_COMBINE") {
		if (p.required_operations_size() != 1)
			return false;
		const auto* route = operation(p, p.required_operations(0));
		if (!route || route->id().source_instance() != owner.id().source_instance() ||
		    route->host_id() != owner.host_id() || route->workload_phase().rank() != w.rank() ||
		    route->workload_phase().result() != v1::SATISFIED || !window_.contains_interval(*route) ||
		    route->workload_phase().schedule_id() != w.schedule_id() || !verified_schedule(*route) ||
		    (!w.schedule_id().empty() && !verified_dispatch(*route)) || !training_dependency(*route, parent) ||
		    !ordered(*route, route->workload_phase().end(), parent, parent.stamp()))
			return false;
	}
	if (p.phase() == "PIPELINE_BUBBLE") {
		if (p.required_operations_size() != 1)
			return false;
		const auto* producer = operation(p, p.required_operations(0));
		return producer && producer->workload_phase().phase() == w.phase() &&
		       training_dependency(*producer, parent);
	}
	if (w.parallel_mode() == "PP" && (p.phase() == "FORWARD" || p.phase() == "BACKWARD")) {
		auto it = pipeline_producers_.find({step_key(p), p.pipeline_stage(), p.phase()});
		return it != pipeline_producers_.end() && it->second == 1;
	}
	return true;
}

bool WorkloadIndex::verified_schedule(const v1::Event& owner) const {
	const auto& w = owner.workload_phase();
	auto it = schedules_.find({training_run(w), w.global_step(), w.rank()});
	if (it == schedules_.end())
		return w.schedule_id().empty();
	const auto* event = it->second;
	if (!event || event->id().source_instance() != owner.id().source_instance() ||
	    event->host_id() != owner.host_id() || !window_.contains_interval(*event))
		return false;
	const auto& plan = event->workload_phase();
	if (w.schedule_id() != plan.schedule_id() ||
	    (!w.schedule_id().empty() &&
	     (operation(w, w.schedule_id()) != event || plan.operation_id() != w.schedule_id())))
		return false;
	const auto count = plan.expected_contributors();
	const bool terminal = w.phase() == "GRADIENT_ACCUMULATION" || w.phase() == "OPTIMIZER" || w.phase() == "STEP";
	return plan.result() == v1::SATISFIED && count && count <= 64 && !plan.microbatch() &&
	       plan.required_operations().empty() && w.microbatch() < count &&
	       (!terminal || w.microbatch() == count - 1) && plan.pipeline_stage() == w.pipeline_stage() &&
	       plan.parallel_mode() == w.parallel_mode() && plan.world_size() == w.world_size() &&
	       plan.step_contract() == w.step_contract() && plan.rank_set_digest() == w.rank_set_digest() &&
	       plan.branch() == w.branch() && ordered(*event, plan.end(), owner, owner.stamp());
}

const v1::Event* WorkloadIndex::verified_dispatch(const v1::Event& owner) const {
	const auto& w = owner.workload_phase();
	const auto it = dispatches_.find({step_key(w), w.pipeline_stage(), w.rank()});
	if (it == dispatches_.end() || !it->second)
		return nullptr;
	const auto& event = *it->second;
	const auto& plan = event.workload_phase();
	const bool route = w.phase() == "MOE_ROUTE";
	if (event.id().source_instance() != owner.id().source_instance() || event.host_id() != owner.host_id() ||
	    !window_.contains_interval(event) || plan.schedule_id() != w.schedule_id() || !verified_schedule(event) ||
	    !plan.required_operations().empty() || plan.result() != v1::SATISFIED || plan.parallel_mode() != "MOE" ||
	    plan.world_size() != w.world_size() || plan.step_contract() != w.step_contract() ||
	    plan.rank_set_digest() != w.rank_set_digest() || plan.branch() != w.branch() ||
	    !ordered(event, plan.end(), owner, route ? w.end() : owner.stamp()))
		return nullptr;
	const auto& expected = plan.expected_experts();
	if (!w.schedule_id().empty() && (expected.empty() || operation(plan, plan.operation_id()) != &event ||
	                                 static_cast<uint32_t>(expected.size()) != plan.expected_contributors() ||
	                                 (route && std::ranges::find(expected, w.expert_id()) == expected.end())))
		return nullptr;
	return &event;
}

bool WorkloadIndex::bind_operations(const v1::Event& owner, const v1::Event& target, NodeBindings& out) const {
	const auto& w = owner.workload_phase();
	const bool training = w.workload_kind() == "training";
	const auto count = static_cast<uint32_t>(w.required_operations_size());
	const bool structured = training && !w.schedule_id().empty();
	const v1::Event* dispatch_event = nullptr;
	if (w.expected_contributors() && (!training || count != w.expected_contributors()))
		return false;
	if (training) {
		if (!verified_schedule(owner))
			return false;
		if (!structured && count && !schedules_.contains({training_run(w), w.global_step(), w.rank()}))
			out.reasons.insert("training_schedule_missing");
		if ((w.phase() == "PIPELINE_BUBBLE" || w.phase() == "MOE_EXPERT" ||
		     w.phase() == "CHECKPOINT_CONTENTION") &&
		    count != 1)
			return false;
		if (w.phase() == "GRADIENT_ACCUMULATION" && (!count || w.microbatch() != count - 1))
			return false;
		if (w.phase() == "MOE_COMBINE") {
			const auto identity = std::tuple{step_key(w), w.pipeline_stage(), w.rank()};
			auto it = routes_.find(identity);
			if (it == routes_.end() || it->second != count)
				return false;
			if (structured || w.expected_contributors() || dispatches_.contains(identity)) {
				dispatch_event = verified_dispatch(owner);
				if (!dispatch_event ||
				    dispatch_event->workload_phase().expected_contributors() != count)
					return false;
			}
		}
	}
	const bool waits = w.phase() == "STEP" || w.phase() == "PIPELINE_BUBBLE" || w.phase() == "CHECKPOINT_WAIT" ||
	                   w.phase() == "CHECKPOINT_CONTENTION" || w.phase() == "TPOT";
	std::set<uint64_t> contributors;
	size_t joined = 0;
	for (const auto& id : w.required_operations()) {
		if (!window_.scan_candidates())
			return false;
		const auto* record = operation(w, id);
		if (!record)
			return false;
		const auto& parent = *record;
		const auto& p = parent.workload_phase();
		if (window_.gaps.contains(parent.id().source_instance()) || !window_.contains_interval(parent) ||
		    p.result() != v1::SATISFIED || p.measurement_scope() != w.measurement_scope() ||
		    !ordered(parent, p.end(), owner, waits ? w.end() : owner.stamp()))
			return false;
		if (training) {
			if (!training_dependency(parent, owner) || !unique_contribution(parent, owner) ||
			    structured != !p.schedule_id().empty() || !verified_schedule(parent) ||
			    (p.expected_contributors() &&
			     p.expected_contributors() != static_cast<uint32_t>(p.required_operations_size())) ||
			    ((w.phase() == "GRADIENT_ACCUMULATION" ||
			      (w.phase() == "OPTIMIZER" && p.phase() == "BACKWARD")) &&
			     !contributors.insert(p.microbatch()).second) ||
			    (w.phase() == "MOE_COMBINE" && !contributors.insert(p.expert_id()).second))
				return false;
			if (structured && w.phase() == "MOE_EXPERT") {
				dispatch_event = verified_dispatch(parent);
				if (!dispatch_event)
					return false;
			}
			if (p.phase() == "CHECKPOINT_WAIT" || p.phase() == "CHECKPOINT_CONTENTION")
				++joined;
		} else if (parent.id().source_instance() != owner.id().source_instance() ||
		           p.unit_key() != w.unit_key() || p.branch() != w.branch() ||
		           (p.phase().starts_with("KV_") &&
		            (p.phase() != "KV_CONSUME" || !cache_branch(parent).reasons.empty()))) {
			return false;
		}
		auto& edge = out.edges.emplace_back();
		edge.set_relation(v1::RELATION_WORKLOAD_CONSUME);
		edge.set_grade(v1::SEMANTIC);
		edge.set_rule(training ? "R-TRAINING-01/1" : "R-INFERENCE-01/1");
		*edge.mutable_prerequisite() = parent.id();
		*edge.mutable_dependent() = target.id();
		*edge.add_evidence_refs() = parent.id();
		*edge.add_evidence_refs() = owner.id();
		if (structured)
			*edge.add_evidence_refs() = operation(w, w.schedule_id())->id();
		if (dispatch_event)
			*edge.add_evidence_refs() = dispatch_event->id();
	}
	if (training && w.phase() == "MOE_COMBINE") {
		if (!dispatch_event || dispatch_event->workload_phase().expected_experts().empty()) {
			out.reasons.insert("expert_set_missing");
		} else {
			const auto& expected = dispatch_event->workload_phase().expected_experts();
			if (expected.size() != static_cast<int>(contributors.size()) ||
			    !std::ranges::all_of(expected, [&](uint32_t id) { return contributors.contains(id); }))
				return false;
		}
	}
	if (training && w.phase() == "OPTIMIZER" && count &&
	    (contributors.empty() ? count != 1 : count != contributors.size() || w.microbatch() != count - 1))
		return false;
	if (training && w.phase() == "STEP") {
		const Participant id{training_run(w), w.global_step(), w.rank()};
		const auto expected = joins_.find(id);
		if (schedules_.contains(id) && joined != (expected == joins_.end() ? 0 : expected->second))
			return false;
	}
	return true;
}

WorkloadIndex::CacheKey WorkloadIndex::cache_key(const v1::Event& e) {
	const auto& w = e.workload_phase();
	return {e.id().source_instance(),
	        w.workload_kind(),
	        w.run_key(),
	        w.engine_version(),
	        w.engine_epoch(),
	        w.unit_key(),
	        w.branch(),
	        w.attempt(),
	        w.measurement_scope(),
	        w.model_id(),
	        w.model_version(),
	        w.cache_namespace(),
	        w.block_id(),
	        w.reuse_token(),
	        w.shard(),
	        w.kv_generation()};
}

WorkloadIndex::Remote WorkloadIndex::transfer_key(const v1::Event& e) {
	auto cache = cache_key(e);
	const auto& w = e.workload_phase();
	std::get<0>(cache) = w.producer();
	std::get<4>(cache) = w.producer_epoch();
	return {cache, w.consumer(), w.transfer_id()};
}

NodeBindings WorkloadIndex::cache_branch(const v1::Event& e) const {
	NodeBindings result;
	auto reject = []() {
		NodeBindings failure;
		failure.reasons.insert("kv_evidence_missing");
		return failure;
	};
	const auto& w = e.workload_phase();
	if (!w.kv_generation() || w.model_id().empty() || w.model_version().empty() || w.cache_namespace().empty() ||
	    w.block_id().empty() || w.reuse_token().empty())
		return reject();
	const auto& events = cache_.at(cache_key(e));
	if (w.phase() == "KV_TRANSFER_START" && w.producer_epoch()) {
		auto sent = sends_.find(transfer_key(e));
		return sent != sends_.end() && sent->second == &e ? result : reject();
	}
	const auto found = events.find("KV_CONSUME");
	if (found == events.end() || !found->second)
		return reject();
	const auto& consumed = found->second->workload_phase();
	const auto evicted = events.find("KV_EVICT");
	if (evicted != events.end() &&
	    (!evicted->second || !ordered(*found->second, consumed.end(), *evicted->second, evicted->second->stamp())))
		return reject();
	std::vector<Text> phases;
	if (consumed.winner() == "TRANSFER") {
		if (consumed.transfer_id().empty() || consumed.producer().empty() || consumed.consumer().empty() ||
		    consumed.producer() == consumed.consumer())
			return reject();
		phases = {"KV_TRANSFER_START", "KV_TRANSFER_END", "KV_AVAILABLE"};
	} else if (consumed.winner() == "RECOMPUTE")
		phases = {"KV_RECOMPUTE"};
	else if (consumed.winner() == "VERIFIED_HIT")
		phases = {"KV_VERIFIED_HIT"};
	else
		return reject();
	phases.push_back("KV_CONSUME");
	const v1::Event* previous = nullptr;
	for (auto phase : phases) {
		if (!window_.scan_candidates())
			return reject();
		const auto remote = consumed.producer_epoch() && phase == "KV_TRANSFER_START";
		const v1::Event* record = nullptr;
		if (remote) {
			const auto sent = sends_.find(transfer_key(*found->second));
			if (sent != sends_.end())
				record = sent->second;
		} else if (auto it = events.find(phase); it != events.end()) {
			record = it->second;
		}
		if (!record || window_.gaps.contains(record->id().source_instance()))
			return reject();
		const auto& item = *record;
		const auto& state = item.workload_phase();
		if (item.host_id() != (remote ? consumed.producer() : e.host_id()) ||
		    state.producer_epoch() != consumed.producer_epoch() || state.result() != v1::SATISFIED ||
		    !window_.contains_interval(item) || state.transfer_id() != consumed.transfer_id() ||
		    state.producer() != consumed.producer() || state.consumer() != consumed.consumer() ||
		    (phase == "KV_VERIFIED_HIT" && !state.reused_tokens()))
			return reject();
		if (previous) {
			const auto& finish = previous->workload_phase().end();
			if (!ordered(*previous, finish, item, item.stamp()))
				return reject();
			if (&item == &e) {
				auto& edge = result.edges.emplace_back();
				edge.set_relation(v1::RELATION_WORKLOAD_CONSUME);
				edge.set_grade(v1::SEMANTIC);
				edge.set_rule("R-KV-01/1");
				*edge.mutable_prerequisite() = previous->id();
				*edge.mutable_dependent() = e.id();
				*edge.add_evidence_refs() = previous->id();
				*edge.add_evidence_refs() = e.id();
				*edge.add_evidence_refs() = found->second->id();
			}
		}
		previous = &item;
	}
	if (result.edges.empty() && w.phase() != phases.front())
		return reject();
	return result;
}

WorkloadIndex::WorkloadIndex(const Window& window) : remaining_checks_(window.candidate_limit()), window_(window) {
	for (const auto& [id, e] : window.events) {
		if (window.interrupted())
			return;
		if (e->has_batch_membership()) {
			const auto& b = e->batch_membership();
			auto [it, inserted] =
			        batches_.emplace(Batch{id.first, b.run_key(), b.engine_version(), b.engine_epoch(),
			                               b.batch_id(), b.batch_generation()},
			                         e);
			if (!inserted)
				it->second = nullptr;
		}
		const auto& w = e->workload_phase();
		if (!w.operation_id().empty()) {
			auto [it, inserted] =
			        operations_.emplace(Operation{w.workload_kind(), w.run_key(), w.engine_version(),
			                                      w.engine_epoch(), w.attempt(), w.operation_id()},
			                            e);
			if (!inserted)
				it->second = nullptr;
		}
		if (w.producer_epoch() && w.phase() == "KV_TRANSFER_START") {
			auto [it, inserted] = sends_.emplace(transfer_key(*e), e);
			if (!inserted)
				it->second = nullptr;
		}
		if (w.phase().starts_with("KV_")) {
			auto [it, inserted] = cache_[cache_key(*e)].emplace(w.phase(), e);
			if (!inserted)
				it->second = nullptr;
		}
		if (w.has_global_step() && w.workload_kind() == "training") {
			const Participant participant{training_run(w), w.global_step(), w.rank()};
			if (w.phase() == "TRAINING_SCHEDULE") {
				auto [it, inserted] = schedules_.emplace(participant, e);
				if (!inserted)
					it->second = nullptr;
			} else if (w.phase() == "MOE_DISPATCH") {
				auto [it, inserted] =
				        dispatches_.emplace(std::tuple{step_key(w), w.pipeline_stage(), w.rank()}, e);
				if (!inserted)
					it->second = nullptr;
			} else if ((w.phase() == "CHECKPOINT_WAIT" || w.phase() == "CHECKPOINT_CONTENTION") &&
			           w.result() == v1::SATISFIED)
				++joins_[participant];
			else if (w.phase() == "STEP")
				steps_[step_key(w)].push_back(e);
			else if (w.phase() == "MOE_ROUTE")
				++routes_[{step_key(w), w.pipeline_stage(), w.rank()}];
			else if (w.phase() == "CHECKPOINT_WRITE")
				++writes_[{training_run(w), w.rank(), w.checkpoint_id()}];
			else if (w.parallel_mode() == "PP" && (w.phase() == "FORWARD" || w.phase() == "BACKWARD"))
				++pipeline_producers_[{step_key(w), w.pipeline_stage(), w.phase()}];
		}
	}
}

NodeBindings WorkloadIndex::resolve(const v1::Event& event, size_t remaining) {
	NodeBindings output;
	const auto& w = event.workload_phase();
	auto fail = [&](const char* reason) {
		NodeBindings rejected;
		rejected.reasons.insert(reason);
		return rejected;
	};
	if (w.result() != v1::SATISFIED || window_.gaps.contains(event.id().source_instance()))
		return fail("unbound_workload_boundary");
	const auto finish = time_range(w.end());
	if (!finish)
		return fail("unbounded_workload_clock");
	if (w.phase().starts_with("KV_")) {
		output = cache_branch(event);
		if (!output.reasons.empty())
			return output;
		if (remaining < output.edges.size())
			return fail("discovery_budget_exhausted");
		if (!w.has_boundary_ref() && w.required_operations().empty())
			return output;
	}
	auto capacity = [&](const v1::WorkloadPhase& phase) {
		const auto count = static_cast<size_t>(phase.required_operations_size()) + phase.has_boundary_ref();
		return count <= remaining && output.edges.size() <= remaining - count;
	};
	std::set<EventKey> anchors;
	auto bind = [&](const v1::Event& owner, const v1::EventId& ref, const v1::Event* batch) {
		if (!window_.scan_candidates())
			return false;
		const auto* anchor = window_.find_event(key(ref));
		if (!anchor || !valid_anchor(*anchor) || anchor->host_id() != owner.host_id() ||
		    !window_.contains_interval(*anchor) || window_.gaps.contains(ref.source_instance()) ||
		    window_.gaps.contains(owner.id().source_instance()) || !anchors.insert(key(ref)).second)
			return false;
		if (!compatible_boundary(batch ? *batch : owner, *anchor) ||
		    (batch && owner.execution_scope().has_device() && !compatible_boundary(owner, *anchor)))
			return false;
		for (const auto* id : {&anchor->execution_scope().device(), &anchor->execution_scope().context(),
		                       &anchor->execution_scope().stream()})
			if (stable(*id) && !window_.lifecycle_allows(*anchor, *id))
				return false;
		const auto& observed = dependency_time(*anchor, true);
		const auto& boundary = *end(batch ? *batch : owner);
		auto a = time_range(observed), b = time_range(boundary);
		if (!a || !b ||
		    (comparable(*anchor, observed, owner, boundary) ? observed.raw_ns() > boundary.raw_ns()
		                                                    : a->latest > b->earliest) ||
		    (comparable(owner, boundary, event, w.end()) ? boundary.raw_ns() > w.end().raw_ns()
		                                                 : b->latest > finish->earliest))
			return false;
		auto& edge = output.edges.emplace_back();
		edge.set_grade(v1::SEMANTIC);
		edge.set_rule(batch ? "R-BATCH-01/1" : "R-WORKLOAD-01/1");
		edge.set_relation(batch ? v1::RELATION_BATCH_DEPENDENCY : v1::RELATION_WORKLOAD_CONSUME);
		*edge.mutable_prerequisite() = ref;
		*edge.mutable_dependent() = event.id();
		*edge.add_evidence_refs() = ref;
		*edge.add_evidence_refs() = owner.id();
		if (batch)
			*edge.add_evidence_refs() = batch->id();
		return true;
	};
	if (w.phase() == "STEP" && w.step_contract() == "ALL") {
		const auto it = steps_.find(step_key(w));
		if (it == steps_.end() || !w.world_size() || it->second.size() != w.world_size())
			return fail("incomplete_step_membership");
		if (it->second.size() > std::min(remaining, remaining_checks_))
			return fail("discovery_budget_exhausted");
		remaining_checks_ -= it->second.size();
		if (!member_set(w))
			return fail("step_membership_conflict");
		std::set<uint32_t> seen;
		std::set<Text> sources;
		for (auto* member : it->second) {
			const auto& m = member->workload_phase();
			if (!window_.scan_candidates() || !capacity(m))
				return fail("discovery_budget_exhausted");
			if (!m.has_rank() || m.rank() >= w.world_size() || !seen.insert(m.rank()).second ||
			    !sources.insert(member->id().source_instance()).second ||
			    m.engine_epoch() != w.engine_epoch() || m.world_size() != w.world_size() ||
			    m.rank_set_digest() != w.rank_set_digest() || m.parallel_mode() != w.parallel_mode() ||
			    m.step_contract() != w.step_contract() || m.measurement_scope() != w.measurement_scope() ||
			    m.result() != v1::SATISFIED || (!m.has_boundary_ref() && m.required_operations().empty()) ||
			    !window_.contains_interval(*member) ||
			    window_.gaps.contains(member->id().source_instance()) ||
			    !ordered(*member, m.end(), event, w.end()) || !bind_operations(*member, event, output) ||
			    (m.has_boundary_ref() && !bind(*member, m.boundary_ref(), nullptr)))
				return fail("step_membership_conflict");
		}
		return output;
	}
	if (!remaining || !capacity(w))
		return fail("discovery_budget_exhausted");
	if (!bind_operations(event, event, output))
		return fail("unverified_workload_dependency");
	const auto* ref = w.has_boundary_ref() ? &w.boundary_ref() : nullptr;
	const v1::Event* batch = nullptr;
	if (!w.batch_id().empty()) {
		auto it = batches_.find({event.id().source_instance(), w.run_key(), w.engine_version(),
		                         w.engine_epoch(), w.batch_id(), w.batch_generation()});
		if (it == batches_.end() || !it->second || it->second->host_id() != event.host_id())
			return fail("unverified_batch_membership");
		batch = it->second;
		const auto& b = batch->batch_membership();
		if (b.result() != v1::SATISFIED || !elapsed(b.end(), w.end()))
			return fail("unverified_batch_membership");
		bool member = false;
		for (const auto& m : b.members()) {
			if (!window_.scan_candidates())
				return fail("discovery_budget_exhausted");
			if (m.unit_key() == w.unit_key() && m.branch() == w.branch() && m.attempt() == w.attempt()) {
				member = true;
				break;
			}
		}
		if (!member)
			return fail("unverified_batch_membership");
		if (b.has_boundary_ref()) {
			if (ref && key(*ref) != key(b.boundary_ref()))
				return fail("batch_boundary_conflict");
			ref = &b.boundary_ref();
		}
	}
	if (!ref && !output.edges.empty()) {
		if (batch)
			output.reasons.insert("unbound_workload_boundary");
		return output;
	}
	if (ref && remaining == output.edges.size())
		return fail("discovery_budget_exhausted");
	if (!ref || !bind(event, *ref, batch))
		return fail("unbound_workload_boundary");
	return output;
}
}  // namespace etrace::causality::detail
