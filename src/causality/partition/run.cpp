#include <algorithm>
#include "causality/partition/collective_reduction.h"
#include "causality/partition/frontier.h"
#include "causality/partition/window_graph.h"
#include "causality/rules.h"
#include "platform/digest.h"

namespace etrace::causality::partition {
namespace {
bool eligible(const v1::Event& e, const v1::WindowInput& input) {
	if (!valid(e) || e.job_id() != input.job_id() || !e.has_execution() ||
	    e.execution().kind() != v1::RESOURCE_SERVICE || !e.execution().predecessors_complete() ||
	    e.has_replay_resource() || e.has_execution_scope() || e.has_actor() || e.has_allocation() ||
	    e.has_delay_controls() || e.has_replay_release_ns() || e.resources_size() != 1 ||
	    e.resources(0).kind() != "execution_fence" || !stable(e.resources(0)) ||
	    e.resources(0).scope() != e.host_id() || !elapsed(start(e), e.execution().end()))
		return false;
	auto a = time_range(start(e));
	auto b = time_range(e.execution().end());
	return a && b && a->earliest == a->latest && b->earliest == b->latest && a->earliest >= input.begin_ns() &&
	       b->latest <= input.end_ns() && b->latest > a->latest &&
	       std::ranges::all_of(e.dependencies(), [&](const auto& dep) {
		       return !dep.has_via_gate() && dep.relation() == v1::EXECUTION_ORDER &&
		              key(dep.resource()) == key(e.resources(0)) && stable(dep.resource());
	       });
}

bool close_run(const v1::WindowInput& group, v2::LeafGraph& result, const SolveBudget& budget) {
	if (result.runs_size() >= 4096 || group.events().empty())
		return false;
	v1::Diagnosis proof;
	Window window(group, budget, proof);
	if (proof.truncated() || !window.gaps.empty() ||
	    window.events.size() != static_cast<size_t>(group.events_size()))
		return false;
	uint64_t cost = 0;
	for (int i = 0; i < group.events_size(); ++i) {
		const auto& e = group.events(i);
		if (budget.interrupted() || (i && evaluate(window, e, e.dependencies(0)).grade() != v1::SEMANTIC))
			return false;
		if (!add_duration(cost, distance(start(e).normalized_ns(), e.execution().end().normalized_ns()), cost))
			return false;
	}
	auto& run = *result.add_runs();
	run.set_first(group.events(0).SerializeAsString());
	run.set_last(group.events(group.events_size() - 1).SerializeAsString());
	run.set_service_ns(cost);
	run.set_rows(group.events_size());
	return true;
}
using Coverage = std::map<std::string, std::map<uint64_t, uint64_t>>;
bool boundary(const Coverage& verified, const v1::Event& before, const v1::Event& after, const v1::Dependency& dep,
              const SolveBudget& budget) {
	v1::WindowInput pair;
	pair.set_job_id(after.job_id());
	pair.set_end_ns(INT64_MAX);
	*pair.add_events() = before;
	*pair.add_events() = after;
	v1::Diagnosis proof;
	Window view(pair, budget, proof);
	if (view.events.size() != 2 || proof.coverage().rejected_events())
		return false;
	const auto& source = before.id().source_instance();
	if (source == after.id().source_instance() && view.gaps.contains(source)) {
		const auto& intervals = verified.at(source);
		if (before.host_id() != after.host_id() || before.provider() != after.provider() ||
		    before.id().sequence() >= after.id().sequence() ||
		    before.id().sequence() < intervals.begin()->first ||
		    after.id().sequence() > intervals.rbegin()->second)
			return false;
		// The two endpoints omit intermediate runs whose contiguous sequence coverage was verified at merge.
		view.gaps.erase(source);
	}
	return !budget.interrupted() && !proof.truncated() && evaluate(view, after, dep).grade() == v1::SEMANTIC;
}

using Exit = std::pair<std::string, uint64_t>;
void compress(const v1::WindowInput& input, v2::LeafGraph& graph, const SolveBudget& budget,
              const std::set<Exit>& cuts) {
	if (input.events().empty() || input.truncated())
		return;
	v1::WindowInput group;
	group.set_job_id(input.job_id());
	group.set_begin_ns(input.begin_ns());
	group.set_end_ns(input.end_ns());
	v2::LeafGraph compressed;
	const v1::Event* previous = nullptr;
	for (const auto& e : input.events()) {
		if (budget.interrupted() || !eligible(e, input))
			return;
		if (previous &&
		    (e.dependencies_size() != 1 || key(e.dependencies(0).prerequisite()) != key(previous->id()) ||
		     e.id().source_instance() != previous->id().source_instance() ||
		     e.id().sequence() - previous->id().sequence() != 1 ||
		     (!cuts.empty() && cuts.contains({previous->id().source_instance(), previous->id().sequence()})))) {
			if (!close_run(group, compressed, budget))
				return;
			group.clear_events();
		}
		*group.add_events() = e;
		previous = &e;
	}
	if (close_run(group, compressed, budget) &&
	    graph.ByteSizeLong() + compressed.ByteSizeLong() + 128 <= budget.max_result_bytes)
		graph.mutable_runs()->Swap(compressed.mutable_runs());
}

}  // namespace

void compress_runs(const v1::WindowInput& input, v2::LeafGraph& graph, const SolveBudget& budget) {
	compress(input, graph, budget, {});
}

bool WindowGraph::expose(const v1::EventId& target, const SolveBudget& budget, const EvidenceReader& read,
                         size_t remaining_bytes) {
	if (!fixed_ || runs_.empty() || runs_.size() != evidence_.size())
		return false;
	std::set<Exit> cuts{{target.source_instance(), target.sequence()}};
	std::vector<std::pair<Exit, Exit>> bounds;
	for (const auto& run : runs_) {
		v1::Event first, last;
		if (budget.interrupted() || !first.ParseFromString(run.first()) || !last.ParseFromString(run.last()))
			return false;
		bounds.emplace_back(Exit{first.id().source_instance(), first.id().sequence()},
		                    Exit{last.id().source_instance(), last.id().sequence()});
		for (const auto& link : first.dependencies()) {
			cuts.emplace(link.prerequisite().source_instance(), link.prerequisite().sequence());
			if (cuts.size() > budget.max_edges + 1)
				return false;
		}
	}
	const auto required = cuts;
	for (const auto& range : bounds)
		cuts.erase(range.second);
	if (cuts.empty())
		return true;
	if (cuts.size() + runs_.size() > 4096)
		return false;
	std::set<std::string> expand;
	for (size_t i = 0; i < bounds.size(); ++i) {
		auto cut = cuts.lower_bound(bounds[i].first);
		if (cut != cuts.end() && *cut < bounds[i].second)
			expand.insert(evidence_[i]);
	}
	if (expand.empty() || expand.contains(""))
		return false;
	std::vector<v2::LeafGraph::Run> revised;
	std::vector<std::string> digests;
	size_t bytes = 0;
	auto add = [&](const v2::LeafGraph::Run& run, const std::string& digest) {
		bytes += run.ByteSizeLong();
		if (bytes > budget.max_input_bytes || revised.size() >= 4096)
			return false;
		revised.push_back(run);
		digests.push_back(digest);
		return true;
	};
	for (size_t i = 0; i < runs_.size(); ++i) {
		const auto& digest = evidence_[i];
		if (!expand.contains(digest)) {
			if (!add(runs_[i], digest))
				return false;
			continue;
		}
		if (i && digest == evidence_[i - 1])
			continue;
		if (budget.interrupted() || !remaining_bytes)
			return false;
		auto raw = read(digest);
		v1::WindowInput leaf;
		if (raw.size() > remaining_bytes || sha256_hex(raw) != digest || !leaf.ParseFromString(raw) ||
		    static_cast<size_t>(leaf.events_size()) > budget.max_events)
			return false;
		remaining_bytes -= raw.size();
		v2::LeafGraph split;
		compress(leaf, split, budget, required);
		if (split.runs().empty())
			return false;
		for (const auto& run : split.runs())
			if (!add(run, digest))
				return false;
	}
	runs_.swap(revised);
	evidence_.swap(digests);
	endpoint_bytes_ = bytes;
	return true;
}

std::optional<v1::Diagnosis> WindowGraph::fold(v1::WindowInput& input, const SolveBudget& budget,
                                               Frontier* frontier) const {
	if (!fixed_ || runs_.empty() || 2 * runs_.size() > budget.max_events || budget.reference_baseline_ns)
		return {};
	// The only admissible runs are execution fences. An activity or attestation source cannot double as one.
	if (!budget.device_sources.empty()) {
		if (partition_inventory(budget.device_sources, budget).status != Status::ok)
			return {};
		for (const auto& device : budget.device_sources)
			if (device.job == input.job_id() &&
			    (sources_.contains(device.source) || sources_.contains(device.attestor)))
				return {};
	}
	struct Ends {
		v1::Event first, last;
	};
	std::vector<Ends> ends(runs_.size());
	std::map<EventKey, size_t> exits;
	Coverage intervals;
	std::vector<DagNode> graph(runs_.size());
	size_t total = 0, edges = 0;
	for (size_t i = 0; i < runs_.size(); ++i) {
		const auto& run = runs_[i];
		auto& [first, last] = ends[i];
		if (budget.interrupted() || !first.ParseFromString(run.first()) || !last.ParseFromString(run.last()) ||
		    !eligible(first, input) || !eligible(last, input) || !run.rows() || !run.service_ns() ||
		    first.id().source_instance() != last.id().source_instance() ||
		    last.id().sequence() < first.id().sequence() ||
		    last.id().sequence() - first.id().sequence() != run.rows() - 1 ||
		    !exits.emplace(key(last.id()), i).second ||
		    !intervals[first.id().source_instance()]
		             .emplace(first.id().sequence(), last.id().sequence())
		             .second)
			return {};
		total += run.rows();
		graph[i].duration = run.service_ns();
	}
	if (intervals.size() != sources_.size())
		return {};
	for (const auto& [id, ranges] : intervals) {
		auto source = sources_.find(id);
		if (source == sources_.end() || source->second.required ||
		    source->second.rows - 1 != source->second.last - source->second.first)
			return {};
		uint64_t seen = 0;
		for (auto [first, last] : ranges) {
			if (first != source->second.first + seen)
				return {};
			seen += last - first + 1;
		}
		if (seen != source->second.rows)
			return {};
	}
	auto checks = budget;
	checks.device_sources.clear();
	for (size_t i = 0; i < runs_.size(); ++i) {
		std::set<size_t> parents;
		for (const auto& dep : ends[i].first.dependencies()) {
			auto prior = exits.find(key(dep.prerequisite()));
			if (++edges > budget.max_edges || prior == exits.end() ||
			    !parents.insert(prior->second).second ||
			    !boundary(intervals, ends[prior->second].last, ends[i].first, dep, checks))
				return {};
		}
		graph[i].prerequisites.assign(parents.begin(), parents.end());
	}
	const auto target = exits.find(key(input.target()));
	if (target == exits.end())
		return {};
	std::vector<std::string> ids;
	for (size_t i = 0; i < runs_.size(); ++i)
		ids.push_back(sha256_hex(evidence_[i] + runs_[i].SerializeAsString()));
	const auto path = frontier ? frontier->propagate(graph, target->second, ids, budget)
	                           : critical_path(graph, target->second);
	if (!path.duration || budget.interrupted())
		return {};
	v1::Diagnosis out;
	out.set_status("COMPLETE");
	out.set_metric_semantics_version(2);
	out.set_graph_revision(input.revision());
	out.set_tenant(input.tenant());
	out.set_job_id(input.job_id());
	out.set_clock_quality("calibrated");
	*out.mutable_target() = input.target();
	out.mutable_coverage()->set_accepted_events(total);
	auto* critical = out.mutable_critical_path();
	critical->mutable_duration()->set_lower_ns(*path.duration);
	critical->mutable_duration()->set_upper_ns(*path.duration);
	for (size_t i = 0; i < runs_.size(); ++i) {
		auto& aggregate = *out.add_aggregate_nodes();
		aggregate.set_predicate(v1::ALL);
		aggregate.set_aggregate_id(ids[i]);
		aggregate.set_complete(true);
		aggregate.set_reason("fixed_execution_chain");
		aggregate.set_slack_ns(path.slack_ns[i]);
		for (auto* event : {&ends[i].first, &ends[i].last}) {
			if (event == &ends[i].last && runs_[i].rows() == 1)
				continue;
			*aggregate.add_membership_refs() = event->id();
			*out.add_evidence_refs() = event->id();
		}
		for (auto parent : graph[i].prerequisites) {
			auto& edge = *out.add_aggregate_edges();
			edge.mutable_prerequisite()->set_aggregate_id(ids[parent]);
			edge.mutable_dependent()->set_aggregate_id(ids[i]);
			edge.set_relation(v1::EXECUTION_ORDER);
			edge.set_rule("R-EXEC-01/1");
			edge.set_grade(v1::SEMANTIC);
		}
	}
	for (auto i : path.first_work)
		*out.add_root_candidates() = ends[i].first.id();
	for (auto i : path.critical)
		critical->add_critical_node_refs()->set_aggregate_id(ids[i]);
	if (out.ByteSizeLong() + 65536 > budget.max_result_bytes)
		return {};
	input.set_targeted_slice(true);
	for (size_t i = 0; i < ends.size(); ++i) {
		*input.add_events() = std::move(ends[i].first);
		if (runs_[i].rows() > 1)
			*input.add_events() = std::move(ends[i].last);
	}
	return out;
}
}  // namespace etrace::causality::partition
