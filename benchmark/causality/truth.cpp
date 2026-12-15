#include <algorithm>
#include <iomanip>
#include <iostream>
#include <set>
#include <string>
#include <vector>

#include "causality/engine.h"

namespace {
using namespace etrace::causality;

enum class Fixture { dispatch, lock, thread, rank };
enum class Variation { aligned, wrong_instance, wrong_host, missing, gap, late, no_token, descriptor, ambiguous };

struct Label {
	const char* name;
	Fixture fixture;
	Variation variation;
	std::set<std::string> expected;
	std::string root;
	bool incomplete = false;
};

const std::vector<Label> labels{
        {"dispatch", Fixture::dispatch, Variation::aligned, {"wake>run:SCHED_DISPATCH"}, {}},
        {"other_wakeup", Fixture::dispatch, Variation::wrong_instance, {}, {}},
        {"lost_wakeup", Fixture::dispatch, Variation::gap, {}, {}, true},
        {"impossible_wakeup", Fixture::dispatch, Variation::late, {}, {}},
        {"handoff", Fixture::lock, Variation::aligned, {"unlock>acquire:LOCK_RELEASE"}, {}},
        {"reused_lock", Fixture::lock, Variation::wrong_instance, {}, {}},
        {"unrelated_owner", Fixture::lock, Variation::wrong_host, {}, {}},
        {"missing_unlock", Fixture::lock, Variation::missing, {}, {}, true},
        {"two_unlocks", Fixture::lock, Variation::ambiguous, {}, {}, true},
        {"runnable", Fixture::thread, Variation::aligned, {"queue>execute:THREAD_ORDER"}, "queue"},
        {"thread_reuse", Fixture::thread, Variation::wrong_instance, {}, {}},
        {"overlap", Fixture::thread, Variation::late, {}, {}},
        {"missing_thread", Fixture::thread, Variation::gap, {}, {}, true},
        {"rank_propagation",
         Fixture::rank,
         Variation::aligned,
         {"queue>arrival:THREAD_ORDER", "arrival>ready:COLLECTIVE_PHASE", "ready>peer:COLLECTIVE_PHASE"},
         "queue"},
        {"separate_epoch", Fixture::rank, Variation::wrong_instance, {}, {}},
        {"skew_only", Fixture::rank, Variation::no_token, {}, {}},
        {"missing_ready", Fixture::rank, Variation::missing, {}, {}, true},
        {"descriptor_mismatch", Fixture::rank, Variation::descriptor, {}, {}},
        {"rank_gap", Fixture::rank, Variation::gap, {}, {}, true},
};

void stamp(v1::ClockStamp* time, uint64_t ns) {
	time->set_domain("monotonic");
	time->set_raw_ns(ns);
	time->set_normalized_ns(ns);
	time->set_calibration_epoch(1);
	time->set_uncertainty_ns(0);
}

v1::Event& event(v1::WindowInput& input, std::string source, uint64_t time) {
	auto& e = *input.add_events();
	e.mutable_id()->set_source_instance(std::move(source));
	e.mutable_id()->set_sequence(1);
	e.set_schema_version(1);
	e.set_host_id("h");
	e.set_provider("bench");
	e.set_job_id("job");
	e.set_point_predecessors_complete(true);
	stamp(e.mutable_stamp(), time);
	*input.mutable_target() = e.id();
	return e;
}

v1::Identity identity(std::string kind, std::string name, std::string scope = "h") {
	v1::Identity id;
	id.set_scope(std::move(scope));
	id.set_kind(std::move(kind));
	id.set_opaque_id(std::move(name));
	id.set_generation(1);
	return id;
}

void phase(v1::Event& e, uint32_t rank, v1::Phase phase) {
	*e.add_resources() = identity("collective_group", "team", "job");
	auto* c = e.mutable_collective();
	c->set_rank(rank);
	c->set_group_uuid("team");
	c->set_membership_epoch(1);
	c->set_sequence_namespace("tested");
	c->set_sequence(5);
	c->set_phase(phase);
	c->set_outcome(v1::SATISFIED);
	c->add_members(0);
	c->add_members(1);
	c->mutable_operation()->set_name("allreduce");
	c->mutable_operation()->set_dtype("fp32");
	c->mutable_operation()->set_count(32);
}

v1::WindowInput observations(Fixture fixture, Variation variant) {
	v1::WindowInput input;
	input.set_tenant("benchmark");
	input.set_job_id("job");
	input.set_revision(1);
	input.set_end_ns(100);
	const auto thread = identity("thread", "task");
	auto& noise = event(input, "noise", 10);
	*noise.mutable_actor() = identity("thread", "timer");
	noise.mutable_execution()->set_kind(v1::CPU_EXECUTION);
	stamp(noise.mutable_execution()->mutable_end(), 60);
	auto* upstream = &noise;
	if (fixture == Fixture::dispatch) {
		auto& wake = event(input, "wake", variant == Variation::late ? 45 : 20);
		*wake.mutable_actor() = thread;
		wake.mutable_transition()->set_previous(v1::BLOCKED);
		wake.mutable_transition()->set_next(v1::RUNNABLE);
		wake.mutable_transition()->set_runnable_id("work");
		auto& run = event(input, "run", 40);
		*run.mutable_actor() = thread;
		run.mutable_transition()->set_previous(v1::RUNNABLE);
		run.mutable_transition()->set_next(v1::RUNNING);
		run.mutable_transition()->set_runnable_id(variant == Variation::wrong_instance ? "other" : "work");
		upstream = &wake;
	} else if (fixture == Fixture::lock) {
		for (const auto* name : {"unlock", "other", "acquire"}) {
			const std::string_view operation(name);
			const bool owner = operation != "acquire";
			if ((operation == "other" && variant != Variation::ambiguous) ||
			    (owner && variant == Variation::missing))
				continue;
			auto& e = event(input, name, owner ? 30 : 40);
			*e.mutable_actor() = identity("thread", name);
			*e.add_resources() = identity("lock", "obj");
			if (owner && variant == Variation::wrong_instance)
				e.mutable_resources(0)->set_generation(2);
			if (owner && variant == Variation::wrong_host)
				e.set_host_id("elsewhere");
			e.mutable_synchronization()->set_action(owner ? v1::Synchronization::RELEASE
			                                              : v1::Synchronization::ACQUIRE);
			e.mutable_synchronization()->set_outcome(v1::SATISFIED);
			e.mutable_synchronization()->set_matched_operation("handoff");
		}
	} else {
		auto& queue = event(input, "queue", 10);
		*queue.mutable_actor() = thread;
		queue.mutable_execution()->set_kind(v1::CPU_RUNNABLE);
		queue.mutable_execution()->set_predecessors_complete(true);
		stamp(queue.mutable_execution()->mutable_end(), variant == Variation::late ? 45 : 40);
		upstream = &queue;
		if (fixture == Fixture::thread) {
			auto& run = event(input, "execute", 40);
			*run.mutable_actor() = thread;
			if (variant == Variation::wrong_instance)
				run.mutable_actor()->set_generation(2);
			run.mutable_execution()->set_kind(v1::CPU_EXECUTION);
			run.mutable_execution()->set_predecessors_complete(true);
			stamp(run.mutable_execution()->mutable_end(), 60);
		} else {
			auto& arrival = event(input, "arrival", 40);
			*arrival.mutable_actor() = thread;
			phase(arrival, 0, v1::HOST_ARRIVAL);
			const auto link = identity("collective_transfer", "transfer", "job");
			if (variant != Variation::missing) {
				auto& ready = event(input, "ready", 50);
				phase(ready, 0, v1::DEVICE_READY);
				if (variant != Variation::no_token)
					*ready.add_resources() = link;
				upstream = &ready;
			}
			auto& peer = event(input, "peer", 60);
			peer.set_host_id("h2");
			phase(peer, 1, v1::TRANSFER);
			if (variant != Variation::no_token)
				*peer.add_resources() = link;
			if (variant == Variation::wrong_instance)
				peer.mutable_collective()->set_membership_epoch(2);
			if (variant == Variation::descriptor)
				peer.mutable_collective()->mutable_operation()->set_count(12);
		}
	}
	if (variant == Variation::gap) {
		const auto target = input.target();
		auto& gap = event(input, "loss", 50);
		gap.mutable_gap()->set_affected_source(upstream->id().source_instance());
		*input.mutable_target() = target;
	}
	return input;
}

}  // namespace

int main() {
	size_t tp = 0, fp = 0, fn = 0, negatives = 0, false_cases = 0, unknown = 0, root_hits = 0, roots = 0;
	bool correct = true;
	for (const auto& label : labels) {
		auto input = observations(label.fixture, label.variation);
		const auto out = solve(input);
		std::set<std::string> confirmed;
		for (const auto& edge : out.edges()) {
			if (edge.grade() == v1::SEMANTIC)
				confirmed.emplace(edge.prerequisite().source_instance() + ">" +
				                  edge.dependent().source_instance() + ":" +
				                  v1::Relation_Name(edge.relation()));
		}
		for (const auto& edge : confirmed)
			(label.expected.contains(edge) ? tp : fp)++;
		for (const auto& expected : label.expected)
			fn += !confirmed.contains(expected);
		if (label.expected.empty()) {
			++negatives;
			false_cases += !confirmed.empty();
		}
		const bool abstained = out.status() == "PARTIAL" || out.truncated();
		unknown += abstained;
		if (!label.root.empty()) {
			++roots;
			root_hits += out.ranked_causes_size() &&
			             out.ranked_causes(0).event().source_instance() == label.root &&
			             out.ranked_causes(0).grade() == v1::SEMANTIC;
		}
		input.mutable_events()->SwapElements(0, input.events_size() - 1);
		const bool stable = solve(input).SerializeAsString() == out.SerializeAsString();
		correct &= stable && confirmed == label.expected && (!label.incomplete || abstained);
		std::cout << "case=" << label.name << " status=" << out.status() << " confirmed=" << confirmed.size()
		          << " expected=" << label.expected.size() << " stable=" << stable << '\n';
	}
	const auto ratio = [](size_t n, size_t d) { return d ? static_cast<double>(n) / d : 0.0; };
	std::cout << std::fixed << std::setprecision(4) << "cases=" << labels.size() << " tp=" << tp << " fp=" << fp
	          << " fn=" << fn << " precision=" << ratio(tp, tp + fp) << " recall=" << ratio(tp, tp + fn)
	          << " partial=" << unknown << " unknown_rate=" << ratio(unknown, labels.size())
	          << " false_confirmations=" << false_cases << "/" << negatives
	          << " negative_false_rate=" << ratio(false_cases, negatives) << " root_top1=" << root_hits << "/"
	          << roots << '\n';
	return correct && root_hits == roots && tp && negatives ? 0 : 1;
}
