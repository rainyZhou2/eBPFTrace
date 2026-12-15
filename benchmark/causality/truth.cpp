#include <algorithm>
#include <iomanip>
#include <iostream>
#include <map>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include "causality/engine.h"

namespace {
using namespace etrace::causality;

enum class Fixture { dispatch, lock, thread, rank, quota, io, reclaim, tcp };
enum class Variation {
	aligned,
	control,
	wrong_instance,
	wrong_host,
	missing,
	gap,
	late,
	no_token,
	descriptor,
	ambiguous,
	wrong_group,
	overlap,
	duplicate
};

struct Label {
	const char* name;
	Fixture fixture;
	Variation variation;
	std::set<std::string> expected;
	std::string root;
	bool incomplete = false;
	std::string_view observed{};
	size_t candidates{};
};

const std::vector<Label> labels{
        {"dispatch", Fixture::dispatch, Variation::aligned, {"wake>run:SCHED_DISPATCH"}, {}},
        {"other_wakeup", Fixture::dispatch, Variation::wrong_instance, {}, {}},
        {"lost_wakeup", Fixture::dispatch, Variation::gap, {}, {}, true},
        {"impossible_wakeup", Fixture::dispatch, Variation::late, {}, {}},
        {"uncontended", Fixture::lock, Variation::control, {}, {}},
        {"handoff_gap", Fixture::lock, Variation::gap, {}, {}, true},
        {"handoff", Fixture::lock, Variation::aligned, {"unlock>acquire:LOCK_RELEASE"}, {}},
        {"reused_lock", Fixture::lock, Variation::wrong_instance, {}, {}},
        {"unrelated_owner", Fixture::lock, Variation::wrong_host, {}, {}},
        {"missing_unlock", Fixture::lock, Variation::missing, {}, {}, true},
        {"two_unlocks", Fixture::lock, Variation::ambiguous, {}, {}, true, {}, 2},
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
        {"skew_only", Fixture::rank, Variation::no_token, {}, {}, true, {}, 3},
        {"missing_ready", Fixture::rank, Variation::missing, {}, {}, true, {}, 2},
        {"descriptor_mismatch", Fixture::rank, Variation::descriptor, {}, {}},
        {"rank_wrong_group", Fixture::rank, Variation::wrong_group, {}, {}},
        {"rank_clock_overlap",
         Fixture::rank,
         Variation::overlap,
         {"queue>arrival:THREAD_ORDER", "arrival>ready:COLLECTIVE_PHASE", "ready>peer:COLLECTIVE_PHASE"},
         "queue"},
        {"rank_resend",
         Fixture::rank,
         Variation::duplicate,
         {"queue>arrival:THREAD_ORDER", "arrival>ready:COLLECTIVE_PHASE", "ready>peer:COLLECTIVE_PHASE"},
         "queue"},
        {"rank_gap", Fixture::rank, Variation::gap, {}, {}, true},
        {"quota_control", Fixture::quota, Variation::control, {}, {}},
        {"quota_overlap", Fixture::quota, Variation::aligned, {}, {}, false, "verified_cfs_rq_overlap"},
        {"quota_reused", Fixture::quota, Variation::wrong_instance, {}, {}},
        {"quota_remote", Fixture::quota, Variation::wrong_host, {}, {}},
        {"quota_gap", Fixture::quota, Variation::gap, {}, {}, true},
        {"io_control", Fixture::io, Variation::control, {}, {}},
        {"io_overlap", Fixture::io, Variation::aligned, {}, {}, false, "verified_bio_overlap"},
        {"io_reused", Fixture::io, Variation::wrong_instance, {}, {}},
        {"io_remote", Fixture::io, Variation::wrong_host, {}, {}},
        {"io_gap", Fixture::io, Variation::gap, {}, {}, true},
        {"reclaim_control", Fixture::reclaim, Variation::control, {}, {}},
        {"reclaim_overlap", Fixture::reclaim, Variation::aligned, {}, {}, false, "nested_memory_service"},
        {"reclaim_reused", Fixture::reclaim, Variation::wrong_instance, {}, {}},
        {"reclaim_remote", Fixture::reclaim, Variation::wrong_host, {}, {}},
        {"reclaim_gap", Fixture::reclaim, Variation::gap, {}, {}, true},
        {"tcp_control", Fixture::tcp, Variation::control, {}, {}},
        {"tcp_overlap", Fixture::tcp, Variation::aligned, {}, {}, false, "socket_retransmit_overlap"},
        {"tcp_reused", Fixture::tcp, Variation::wrong_instance, {}, {}},
        {"tcp_remote", Fixture::tcp, Variation::wrong_host, {}, {}},
        {"tcp_gap", Fixture::tcp, Variation::gap, {}, {}, true},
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

void service(v1::Event& e, uint64_t end) {
	e.mutable_execution()->set_kind(v1::RESOURCE_SERVICE);
	e.mutable_execution()->set_predecessors_complete(true);
	stamp(e.mutable_execution()->mutable_end(), end);
}

void overlap(v1::WindowInput& input, Fixture fixture, Variation variant) {
	auto& fact = event(input, "injector", 30);
	service(fact, fixture == Fixture::tcp ? 30 : 50);
	auto& request = event(input, "request", 20);
	*request.mutable_actor() = identity("thread", "20:21");
	service(request, 60);
	if (fixture == Fixture::quota) {
		auto throttle = identity("cfs_rq_throttle", "12:2");
		throttle.set_generation(30);
		for (auto* e : {&fact, &request}) {
			*e->add_resources() = throttle;
			*e->add_resources() = identity("cgroup_cpu", "12");
			*e->add_resources() = identity("cpu", "2");
		}
		request.mutable_execution()->set_kind(v1::CPU_RUNNABLE);
	} else if (fixture == Fixture::reclaim) {
		*fact.mutable_actor() = request.actor();
		*fact.add_resources() = identity("direct_reclaim", "reclaim");
		*request.add_resources() = identity("page_fault", "fault");
	} else {
		auto* wait = request.mutable_wait();
		wait->set_mode(v1::OPAQUE);
		wait->set_outcome(v1::SATISFIED);
		stamp(wait->mutable_end(), 60);
		if (fixture == Fixture::io) {
			wait->set_wait_id("op");
			auto bio = identity("bio", "op");
			bio.set_generation(20);
			*fact.add_resources() = bio;
			*fact.add_resources() = identity("block_request", "q:30");
			fact.mutable_resources(1)->set_generation(30);
			*fact.add_resources() = identity("block_bytes", "4096");
			*request.add_resources() = bio;
			*request.add_resources() = identity("bio_completed", "op");
			request.mutable_resources(1)->set_generation(50);
		} else {
			*fact.add_resources() = identity("socket_cookie", "365");
			*fact.add_resources() = identity("tcp_retransmit", "365");
			*request.add_resources() = fact.resources(0);
			*request.add_resources() = identity("tcp_wait_data", "wait");
		}
	}
	if (variant == Variation::wrong_instance)
		(fixture == Fixture::reclaim ? fact.mutable_actor() : fact.mutable_resources(0))->set_generation(2);
	if (variant == Variation::wrong_host)
		fact.set_host_id("elsewhere");
	if (variant == Variation::control)
		input.mutable_events()->DeleteSubrange(1, 1);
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
	if (fixture == Fixture::quota || fixture == Fixture::io || fixture == Fixture::reclaim ||
	    fixture == Fixture::tcp) {
		overlap(input, fixture, variant);
		upstream = input.mutable_events(1);
	} else if (fixture == Fixture::dispatch) {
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
			    (owner && (variant == Variation::missing || variant == Variation::control)))
				continue;
			auto& e = event(input, name, owner ? 30 : 40);
			if (owner)
				upstream = &e;
			*e.mutable_actor() = identity("thread", name);
			*e.add_resources() = identity("lock", "obj");
			if (owner && variant == Variation::wrong_instance)
				e.mutable_resources(0)->set_generation(2);
			if (owner && variant == Variation::wrong_host)
				e.set_host_id("elsewhere");
			e.mutable_synchronization()->set_action(owner ? v1::Synchronization::RELEASE
			                                              : v1::Synchronization::ACQUIRE);
			e.mutable_synchronization()->set_outcome(v1::SATISFIED);
			if (variant != Variation::control)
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
			if (variant == Variation::wrong_group) {
				peer.mutable_collective()->set_group_uuid("other");
				peer.mutable_resources(0)->set_opaque_id("other");
			}
			if (variant == Variation::overlap)
				peer.mutable_stamp()->set_uncertainty_ns(15);
			if (variant == Variation::duplicate)
				*input.add_events() = *upstream;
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
	struct Counts {
		size_t tp{}, fp{}, fn{}, observed_tp{}, observed_fp{}, observed_fn{}, expected_partial{}, missed{};
	};
	std::map<Fixture, Counts> families;
	bool correct = true;
	for (const auto& label : labels) {
		auto input = observations(label.fixture, label.variation);
		const auto out = solve(input);
		auto& count = families[label.fixture];
		std::set<std::string> confirmed;
		bool matched = false;
		bool bounded = label.variation != Variation::overlap;
		size_t observed = 0, candidates = 0;
		for (const auto& edge : out.edges()) {
			if (label.variation == Variation::overlap && edge.dependent().source_instance() == "peer" &&
			    edge.prerequisite().source_instance() == "ready")
				bounded = edge.separation().lower_ns() == 0 && edge.separation().upper_ns() == 25;
			if (edge.grade() == v1::OBSERVED &&
			    (edge.reason() == "association_only" || edge.reason() == "peer_candidate_context" ||
			     edge.reason() == "resource_scoped_candidate")) {
				++candidates;
			} else if (edge.grade() == v1::OBSERVED) {
				++observed;
				matched |= edge.relation() == v1::OBSERVED_ASSOCIATION &&
				           edge.prerequisite().source_instance() == "injector" &&
				           edge.dependent().source_instance() == "request" &&
				           edge.reason() == label.observed && edge.evidence_refs_size() == 2;
			}
			if (edge.grade() == v1::SEMANTIC)
				confirmed.emplace(edge.prerequisite().source_instance() + ">" +
				                  edge.dependent().source_instance() + ":" +
				                  v1::Relation_Name(edge.relation()));
		}
		count.observed_tp += matched;
		count.observed_fp += observed - matched;
		count.observed_fn += !matched && !label.observed.empty();
		for (const auto& edge : confirmed) {
			if (label.expected.contains(edge)) {
				++tp;
				++count.tp;
			} else {
				++fp;
				++count.fp;
			}
		}
		for (const auto& expected : label.expected) {
			if (!confirmed.contains(expected)) {
				++count.fn;
				++fn;
			}
		}
		if (label.expected.empty()) {
			++negatives;
			false_cases += !confirmed.empty();
		}
		const bool abstained = out.status() == "PARTIAL" || out.truncated();
		unknown += abstained;
		count.expected_partial += label.incomplete && abstained;
		count.missed += (!label.expected.empty() && label.expected != confirmed) ||
		                (!label.observed.empty() && !matched);
		if (!label.root.empty()) {
			++roots;
			root_hits += out.ranked_causes_size() &&
			             out.ranked_causes(0).event().source_instance() == label.root &&
			             out.ranked_causes(0).grade() == v1::SEMANTIC &&
			             out.ranked_causes(0).path_size() >= 2 &&
			             out.ranked_causes(0).path(0).source_instance() == label.root &&
			             out.ranked_causes(0).path().rbegin()->SerializeAsString() ==
			                     input.target().SerializeAsString();
		}
		input.mutable_events()->SwapElements(0, input.events_size() - 1);
		const bool stable = solve(input).SerializeAsString() == out.SerializeAsString();
		const bool pass = stable && bounded && !out.has_peer_gpu_impact_ns() && confirmed == label.expected &&
		                  (!label.incomplete || abstained) && candidates == label.candidates &&
		                  observed == matched && matched == !label.observed.empty();
		correct &= pass;
		std::cout << "case=" << label.name << " status=" << out.status() << " confirmed=" << confirmed.size()
		          << " observed=" << observed << " candidates=" << candidates << " pass=" << pass
		          << " expected=" << label.expected.size() << " stable=" << stable << '\n';
	}
	constexpr const char* names[]{"dispatch", "lock", "thread", "rank", "quota", "io", "reclaim", "tcp"};
	for (const auto& [family, count] : families)
		std::cout << "synthetic_family=" << names[static_cast<size_t>(family)] << " tp=" << count.tp
		          << " fp=" << count.fp << " fn=" << count.fn << " observed_tp=" << count.observed_tp
		          << " observed_fp=" << count.observed_fp << " observed_fn=" << count.observed_fn
		          << " expected_partial=" << count.expected_partial << " missed=" << count.missed << '\n';
	const auto ratio = [](size_t n, size_t d) { return d ? static_cast<double>(n) / d : 0.0; };
	std::cout << std::fixed << std::setprecision(4) << "cases=" << labels.size() << " tp=" << tp << " fp=" << fp
	          << " fn=" << fn << " precision=" << ratio(tp, tp + fp) << " recall=" << ratio(tp, tp + fn)
	          << " partial=" << unknown << " unknown_rate=" << ratio(unknown, labels.size())
	          << " false_confirmations=" << false_cases << "/" << negatives
	          << " negative_false_rate=" << ratio(false_cases, negatives) << " root_top1=" << root_hits << "/"
	          << roots << '\n';
	return correct && root_hits == roots && tp && negatives ? 0 : 1;
}
