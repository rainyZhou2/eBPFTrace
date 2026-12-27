#include "analysis/workload.h"

#include <algorithm>
#include <vector>

namespace etrace::causality {
namespace {

auto request_key(const v1::WorkloadPhase& w) {
	return std::tuple<std::string_view, std::string_view, uint64_t, std::string_view, uint64_t, std::string_view,
	                  std::string_view, std::string_view>{
	        w.workload_kind(), w.run_key(), w.engine_epoch(),      w.unit_key(),
	        w.attempt(),       w.branch(),  w.measurement_scope(), w.engine_version()};
}

bool contains(const v1::BatchMembership& batch, const v1::WorkloadPhase& request) {
	return batch.run_key() == request.run_key() && batch.engine_epoch() == request.engine_epoch() &&
	       batch.engine_version() == request.engine_version() && batch.batch_id() == request.batch_id() &&
	       batch.batch_generation() == request.batch_generation() && batch.result() == v1::SATISFIED &&
	       std::ranges::any_of(batch.members(), [&](const auto& m) {
		       return m.unit_key() == request.unit_key() && m.attempt() == request.attempt() &&
		              m.branch() == request.branch();
	       });
}
}  // namespace

void measure_workload(v1::Diagnosis& out, const v1::Event& target, const std::map<EventKey, const v1::Event*>& events,
                      std::set<EventKey>& evidence) {
	const auto& w = target.workload_phase();
	if (w.phase() != "OUTPUT" || w.result() != v1::SATISFIED || out.truncated() ||
	    out.coverage().conflicting_ids() || out.coverage().rejected_events() || out.coverage().sources_with_gaps())
		return;
	const v1::Event* request = nullptr;
	const v1::Event* shared = nullptr;
	std::map<uint64_t, const v1::Event*> emissions;
	for (const auto& [id, e] : events) {
		if (e->host_id() != target.host_id() || id.first != target.id().source_instance())
			continue;
		if (e->has_batch_membership() && !w.batch_id().empty() && contains(e->batch_membership(), w)) {
			if (shared)
				return;
			shared = e;
		}
		if (!e->has_workload_phase() || request_key(e->workload_phase()) != request_key(w))
			continue;
		auto& phase = e->workload_phase();
		if (phase.phase() == "REQUEST") {
			if (request || phase.result() != v1::SATISFIED)
				return;
			request = e;
		} else if (phase.phase() == "OUTPUT" && phase.token_index() <= w.token_index()) {
			if (phase.result() != v1::SATISFIED || !emissions.emplace(phase.token_index(), e).second)
				return;
		} else if (phase.phase() == "CANCEL" && id.second <= target.id().sequence())
			return;
	}
	if (!request || emissions.empty())
		return;
	const auto* previous = request;
	const auto* first = emissions.begin()->second;
	uint64_t count = 0;
	std::vector<const v1::Event*> refs{request};
	for (const auto& [index, e] : emissions) {
		if (index != count || !add_duration(count, e->workload_phase().output_tokens(), count) ||
		    !elapsed(*end(*previous), *end(*e)) || previous->id().sequence() >= e->id().sequence())
			return;
		refs.push_back(e);
		previous = e;
	}
	auto emit = [&](const char* name, uint64_t ns, uint64_t divisor = 1) {
		auto* c = out.add_claims();
		c->set_claim_id("claim-" + std::to_string(out.claims_size()));
		c->set_kind(name);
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
	};
	emit("ttft_ns", *elapsed(request->stamp(), *end(*first)));
	if (count > 1)
		emit("tpot_ns", *elapsed(*end(*first), *end(target)), count - 1);
	if (emissions.size() > 1)
		emit("itl_ns", *elapsed(*end(*refs[refs.size() - 2]), *end(target)));
	if (shared && elapsed(*end(*shared), *end(target)) && elapsed(request->stamp(), shared->stamp())) {
		refs = {shared, &target};
		emit("shared_batch_elapsed_ns", *elapsed(shared->stamp(), *end(*shared)));
	}
}
}  // namespace etrace::causality
