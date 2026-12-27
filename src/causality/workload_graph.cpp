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

bool member_set(const v1::WorkloadPhase& w) {
	std::string ranks = "[";
	for (uint32_t rank = 0; rank < w.world_size(); ++rank) {
		if (rank)
			ranks += ',';
		ranks += std::to_string(rank);
	}
	return sha256_hex(ranks + "]") == w.rank_set_digest();
}
}  // namespace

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
	if (events.contains("KV_EVICT"))
		return reject();
	const auto found = events.find("KV_CONSUME");
	if (found == events.end() || !found->second)
		return reject();
	const auto& consumed = found->second->workload_phase();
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
		const auto it = events.find(phase);
		if (it == events.end() || !it->second)
			return reject();
		const auto& item = *it->second;
		const auto& state = item.workload_phase();
		if (item.host_id() != e.host_id() || state.result() != v1::SATISFIED ||
		    !window_.contains_interval(item) || state.transfer_id() != consumed.transfer_id() ||
		    state.producer() != consumed.producer() || state.consumer() != consumed.consumer() ||
		    (phase == "KV_VERIFIED_HIT" && !state.reused_tokens()))
			return reject();
		if (previous) {
			const auto& finish = previous->workload_phase().end();
			if (!comparable(*previous, finish, item, item.stamp()) ||
			    finish.raw_ns() > item.stamp().raw_ns())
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
		if (w.phase().starts_with("KV_")) {
			auto [it, inserted] = cache_[cache_key(*e)].emplace(w.phase(), e);
			if (!inserted)
				it->second = nullptr;
		}
		if (w.phase() == "STEP" && w.has_global_step() && w.workload_kind() == "training")
			steps_[{w.run_key(), w.parallel_group(), w.engine_version(), w.global_step(), w.microbatch(),
			        w.attempt()}]
			        .push_back(e);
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
		if (!output.reasons.empty() || !w.has_boundary_ref())
			return output;
		if (remaining <= output.edges.size())
			return fail("discovery_budget_exhausted");
	}
	std::set<EventKey> anchors;
	auto bind = [&](const v1::Event& owner, const v1::EventId& ref, const v1::Event* batch) {
		const auto* anchor = window_.find_event(key(ref));
		if (!anchor || !valid_anchor(*anchor) || anchor->host_id() != owner.host_id() ||
		    !window_.contains_interval(*anchor) || window_.gaps.contains(ref.source_instance()) ||
		    window_.gaps.contains(owner.id().source_instance()) || !anchors.insert(key(ref)).second)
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
		const auto it = steps_.find({w.run_key(), w.parallel_group(), w.engine_version(), w.global_step(),
		                             w.microbatch(), w.attempt()});
		if (it == steps_.end() || !w.world_size() || it->second.size() != w.world_size())
			return fail("incomplete_step_membership");
		if (it->second.size() > std::min(remaining, remaining_checks_))
			return fail("discovery_budget_exhausted");
		remaining_checks_ -= it->second.size();
		if (!member_set(w))
			return fail("step_membership_conflict");
		std::set<uint32_t> seen;
		for (auto* member : it->second) {
			const auto& m = member->workload_phase();
			if (window_.interrupted())
				return fail("discovery_budget_exhausted");
			if (!m.has_rank() || m.rank() >= w.world_size() || !seen.insert(m.rank()).second ||
			    m.engine_epoch() != w.engine_epoch() || m.world_size() != w.world_size() ||
			    m.rank_set_digest() != w.rank_set_digest() || m.parallel_mode() != w.parallel_mode() ||
			    m.step_contract() != w.step_contract() || m.measurement_scope() != w.measurement_scope() ||
			    m.result() != v1::SATISFIED || !m.has_boundary_ref() ||
			    !bind(*member, m.boundary_ref(), nullptr))
				return fail("step_membership_conflict");
		}
		return output;
	}
	if (!remaining)
		return fail("discovery_budget_exhausted");
	const auto* ref = w.has_boundary_ref() ? &w.boundary_ref() : nullptr;
	const v1::Event* batch = nullptr;
	if (!w.batch_id().empty()) {
		auto it = batches_.find({event.id().source_instance(), w.run_key(), w.engine_version(),
		                         w.engine_epoch(), w.batch_id(), w.batch_generation()});
		if (it == batches_.end() || !it->second || it->second->host_id() != event.host_id())
			return fail("unverified_batch_membership");
		batch = it->second;
		const auto& b = batch->batch_membership();
		if (b.result() != v1::SATISFIED || !elapsed(b.end(), w.end()) ||
		    !std::ranges::any_of(b.members(), [&](const auto& m) {
			    return m.unit_key() == w.unit_key() && m.branch() == w.branch() &&
			           m.attempt() == w.attempt();
		    }))
			return fail("unverified_batch_membership");
		if (b.has_boundary_ref()) {
			if (ref && key(*ref) != key(b.boundary_ref()))
				return fail("batch_boundary_conflict");
			ref = &b.boundary_ref();
		}
	}
	if (!ref || !bind(event, *ref, batch))
		return fail("unbound_workload_boundary");
	return output;
}
}  // namespace etrace::causality::detail
