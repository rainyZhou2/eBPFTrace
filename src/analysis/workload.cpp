#include "analysis/workload.h"

#include <algorithm>
#include <vector>

namespace etrace::causality {
namespace {

using Facts = std::vector<const v1::Event*>;
using Phases = std::map<std::string_view, Facts>;

auto request_key(const v1::WorkloadPhase& w) {
	return std::tuple<std::string_view, std::string_view, uint64_t, std::string_view, uint64_t, std::string_view,
	                  std::string_view, std::string_view>{
	        w.workload_kind(), w.run_key(), w.engine_epoch(),      w.unit_key(),
	        w.attempt(),       w.branch(),  w.measurement_scope(), w.engine_version()};
}

bool contains(const v1::BatchMembership& batch, const v1::WorkloadPhase& request) {
	return batch.run_key() == request.run_key() && batch.engine_epoch() == request.engine_epoch() &&
	       batch.engine_version() == request.engine_version() && request.measurement_scope() == "server" &&
	       batch.result() == v1::SATISFIED && std::ranges::any_of(batch.members(), [&](const auto& m) {
		       return m.unit_key() == request.unit_key() && m.attempt() == request.attempt() &&
		              m.branch() == request.branch();
	       });
}

bool contained(const v1::Event& e, const v1::Event& start, const v1::Event& target) {
	return elapsed(start.stamp(), e.stamp()) && elapsed(*end(e), *end(target));
}

uint64_t interval_union(Facts& facts) {
	std::ranges::sort(facts, {}, [](auto* e) { return e->stamp().raw_ns(); });
	uint64_t total = 0, right = 0;
	for (const auto* e : facts) {
		const auto next = end(*e)->raw_ns();
		if (next > right) {
			total += next - std::max(right, e->stamp().raw_ns());
			right = next;
		}
	}
	return total;
}

struct Measurements {
	v1::Diagnosis& report;
	const v1::Event& target;
	std::set<EventKey>& evidence;

	void emit(std::string_view kind, uint64_t ns, const Facts& refs, uint64_t divisor = 1) {
		auto* c = report.add_claims();
		c->set_claim_id("claim-" + std::to_string(report.claims_size()));
		c->set_kind(std::string(kind));
		c->set_level("L0");
		c->set_unit("ns");
		c->set_state("VERIFIED");
		c->add_rule_versions("workload-v1");
		*c->mutable_target() = target.id();
		c->mutable_bounds()->set_lower_ns(ns / divisor);
		c->mutable_bounds()->set_upper_ns(ns / divisor + (ns % divisor != 0));
		for (auto* e : refs) {
			evidence.insert(key(e->id()));
			*c->add_evidence_refs() = e->id();
		}
	}

	void stages(Phases& groups) {
		Facts all;
		for (auto& [name, facts] : groups) {
			if (facts.empty())
				continue;
			emit(name, interval_union(facts), facts);
			all.insert(all.end(), facts.begin(), facts.end());
		}
		if (!all.empty())
			emit("observed_stage_union_ns", interval_union(all), all);
	}
};

void training(Measurements& m, const std::map<EventKey, const v1::Event*>& events) {
	const auto& w = m.target.workload_phase();
	if (!w.has_global_step() || !w.has_rank())
		return;
	const std::map<std::string_view, std::string_view> labels{
	        {"DATALOADER", "dataloader_ns"},
	        {"H2D", "h2d_ns"},
	        {"FORWARD", "forward_ns"},
	        {"BACKWARD", "backward_ns"},
	        {"OPTIMIZER", "optimizer_ns"},
	        {"COLLECTIVE", "collective_ns"},
	        {"PIPELINE_BUBBLE", "pipeline_bubble_ns"},
	        {"GRADIENT_ACCUMULATION", "gradient_accumulation_ns"},
	        {"MOE_ROUTE", "moe_route_ns"},
	        {"MOE_EXPERT", "moe_expert_ns"},
	        {"MOE_COMBINE", "moe_combine_ns"},
	        {"CHECKPOINT_WAIT", "checkpoint_wait_ns"},
	        {"CHECKPOINT_CONTENTION", "checkpoint_contention_ns"}};
	Phases phases;
	for (const auto& [id, e] : events) {
		const auto& p = e->workload_phase();
		auto label = labels.find(p.phase());
		if (label != labels.end() && id.first == m.target.id().source_instance() &&
		    p.workload_kind() == "training" && p.engine_version() == w.engine_version() &&
		    p.engine_epoch() == w.engine_epoch() && p.run_key() == w.run_key() && p.attempt() == w.attempt() &&
		    p.has_global_step() && p.global_step() == w.global_step() && p.has_rank() && p.rank() == w.rank() &&
		    p.pipeline_stage() == w.pipeline_stage() && p.parallel_group() == w.parallel_group() &&
		    p.result() == v1::SATISFIED && contained(*e, m.target, m.target))
			phases[label->second].push_back(e);
	}
	m.stages(phases);
}
}  // namespace

void measure_workload(v1::Diagnosis& out, const v1::Event& target, const std::map<EventKey, const v1::Event*>& events,
                      std::set<EventKey>& evidence) {
	const auto& w = target.workload_phase();
	if (w.result() != v1::SATISFIED || out.truncated() || out.coverage().conflicting_ids() ||
	    out.coverage().rejected_events() || out.coverage().sources_with_gaps())
		return;
	Measurements m{out, target, evidence};
	if (w.workload_kind() == "training" && w.phase() == "STEP")
		return training(m, events);
	if (w.phase() != "OUTPUT" && w.phase() != "TPOT")
		return;
	const auto trigger = w.phase() == "TPOT";
	const v1::Event* request = nullptr;
	std::map<std::pair<std::string_view, uint64_t>, const v1::Event*> batches;
	std::map<uint64_t, const v1::Event*> emissions;
	const std::map<std::string_view, std::string_view> labels{{"QUEUE", "queue_ns"},
	                                                          {"ADMISSION", "admission_ns"},
	                                                          {"MODEL_LOAD", "model_load_ns"},
	                                                          {"PREEMPT", "preempt_ns"},
	                                                          {"REQUEUE", "requeue_ns"},
	                                                          {"PREFILL", "prefill_ns"},
	                                                          {"DECODE", "decode_ns"},
	                                                          {"MIXED", "mixed_batch_ns"},
	                                                          {"KV_LOOKUP", "kv_lookup_ns"},
	                                                          {"KV_RECOMPUTE", "kv_recompute_ns"},
	                                                          {"KV_ALLOCATE", "kv_allocate_ns"},
	                                                          {"KV_TRANSFER_END", "kv_receive_ns"},
	                                                          {"KV_AVAILABLE", "kv_available_ns"}};
	Phases stages;
	for (const auto& [id, e] : events) {
		if (e->host_id() != target.host_id() || id.first != target.id().source_instance())
			continue;
		if (e->has_batch_membership() && contains(e->batch_membership(), w)) {
			const auto& b = e->batch_membership();
			auto [it, inserted] =
			        batches.emplace(std::pair{std::string_view(b.batch_id()), b.batch_generation()}, e);
			if (!inserted)
				it->second = nullptr;
		}
		if (!e->has_workload_phase() || request_key(e->workload_phase()) != request_key(w))
			continue;
		auto& phase = e->workload_phase();
		if (phase.phase() == "REQUEST") {
			if (request || phase.result() != v1::SATISFIED)
				return;
			request = e;
		} else if (phase.phase() == "OUTPUT" && (trigger || phase.token_index() <= w.token_index())) {
			if (phase.result() != v1::SATISFIED || !emissions.emplace(phase.token_index(), e).second)
				return;
		} else if (phase.phase() == "CANCEL" && id.second <= target.id().sequence()) {
			return;
		} else if (auto label = labels.find(phase.phase());
		           label != labels.end() && phase.result() == v1::SATISFIED) {
			stages[label->second].push_back(e);
		}
	}
	if (!request || emissions.empty())
		return;
	const auto* previous = request;
	const auto* first = emissions.begin()->second;
	uint64_t count = 0;
	Facts refs{request};
	for (const auto& [index, e] : emissions) {
		if (index != count || !add_duration(count, e->workload_phase().output_tokens(), count) ||
		    !elapsed(*end(*previous), *end(*e)) || previous->id().sequence() >= e->id().sequence())
			return;
		refs.push_back(e);
		previous = e;
	}
	if (trigger &&
	    (count != w.output_tokens() || count <= 1 || previous->id().sequence() >= target.id().sequence() ||
	     elapsed(*end(*first), target.stamp()) != 0 || elapsed(*end(*previous), w.end()) != 0))
		return;
	m.emit("ttft_ns", *elapsed(request->stamp(), *end(*first)), refs);
	if (count > 1)
		m.emit("tpot_ns", *elapsed(*end(*first), *end(target)), refs, count - 1);
	if (emissions.size() > 1)
		m.emit("itl_ns", *elapsed(*end(*refs[refs.size() - 2]), *end(target)), refs);
	for (auto& [name, facts] : stages)
		std::erase_if(facts, [&](auto* e) { return !contained(*e, *request, target); });
	for (auto [id, batch] : batches) {
		if (!batch || !contained(*batch, *request, target))
			continue;
		if (auto it = labels.find(batch->batch_membership().phase()); it != labels.end())
			stages[it->second].push_back(batch);
		if (id.first == w.batch_id() && id.second == w.batch_generation())
			m.emit("shared_batch_elapsed_ns", *elapsed(batch->stamp(), *end(*batch)), {batch, &target});
	}
	m.stages(stages);
}
}  // namespace etrace::causality
