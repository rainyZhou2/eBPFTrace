#include "causality/incremental.h"

#include <algorithm>
#include <queue>

#include "causality/solved.h"

namespace etrace::causality {

namespace {
template <typename Get>
uint64_t gate_start(const DagNode& node, size_t k, Get finish) {
	std::vector<uint64_t> times;
	times.reserve(node.prerequisites.size());
	for (auto i : node.prerequisites)
		times.push_back(finish(i));
	std::nth_element(times.begin(), times.begin() + k - 1, times.end());
	return std::max(node.release_ns, times[k - 1]);
}
}  // namespace
IncrementalDag::IncrementalDag(std::vector<DagNode> graph, size_t target, std::map<size_t, size_t> thresholds)
    : graph_(std::move(graph)),
      target_(target),
      thresholds_(std::move(thresholds)),
      order_(graph_.size()),
      children_(graph_.size()),
      baseline_(graph_.size()) {
	if (target_ >= graph_.size())
		return;
	for (auto [node, k] : thresholds_) {
		if (node >= graph_.size() || !k || k > graph_[node].prerequisites.size())
			return;
		const auto& parents = graph_[node].prerequisites;
		if (std::set<size_t>(parents.begin(), parents.end()).size() != parents.size())
			return;
	}
	std::vector<size_t> ready, pending(graph_.size());
	for (size_t node = 0; node < graph_.size(); ++node) {
		if (!graph_[node].duration)
			return;
		baseline_[node] = graph_[node].release_ns;
		pending[node] = graph_[node].prerequisites.size();
		if (!pending[node])
			ready.push_back(node);
		for (auto parent : graph_[node].prerequisites) {
			if (parent >= graph_.size())
				return;
			children_[parent].push_back(node);
		}
	}
	for (size_t index = 0; index < ready.size(); ++index) {
		const auto node = ready[index];
		order_[node] = index;
		if (auto it = thresholds_.find(node); it != thresholds_.end())
			baseline_[node] = gate_start(graph_[node], it->second, [&](size_t i) { return baseline_[i]; });
		if (!add_duration(baseline_[node], *graph_[node].duration, baseline_[node]))
			return;
		for (auto child : children_[node]) {
			baseline_[child] = std::max(baseline_[child], baseline_[node]);
			if (!--pending[child])
				ready.push_back(child);
		}
	}
	if (ready.size() == graph_.size())
		duration_ = baseline_[target_];
}

std::optional<uint64_t> IncrementalDag::replay(const std::map<size_t, uint64_t>& reductions, const SolveBudget& budget,
                                               std::vector<uint64_t>* finishes) {
	recomputed_ = 0;
	if (!duration_ || budget.interrupted())
		return {};
	std::set<std::pair<size_t, size_t>> pending;
	for (const auto& [node, reduction] : reductions) {
		if (node >= graph_.size() || reduction > *graph_[node].duration)
			return {};
		pending.emplace(order_[node], node);
	}
	std::map<size_t, uint64_t> changed;
	while (!pending.empty()) {
		if (budget.interrupted())
			return {};
		const auto node = pending.begin()->second;
		pending.erase(pending.begin());
		++recomputed_;
		uint64_t start = graph_[node].release_ns;
		auto finish_of = [&](size_t parent) {
			const auto found = changed.find(parent);
			return found == changed.end() ? baseline_[parent] : found->second;
		};
		if (auto it = thresholds_.find(node); it != thresholds_.end())
			start = gate_start(graph_[node], it->second, finish_of);
		else
			for (size_t parent : graph_[node].prerequisites)
				start = std::max(start, finish_of(parent));
		const auto adjustment = reductions.find(node);
		const auto reduction = adjustment == reductions.end() ? 0 : adjustment->second;
		const uint64_t finish = start + (*graph_[node].duration - reduction);
		if (finish != baseline_[node]) {
			changed.emplace(node, finish);
			for (auto child : children_[node])
				pending.emplace(order_[child], child);
		}
	}
	if (finishes) {
		*finishes = baseline_;
		for (auto [node, t] : changed)
			(*finishes)[node] = t;
	}
	auto target = changed.find(target_);
	return target == changed.end() ? duration_ : std::optional(target->second);
}

namespace detail {
namespace {

size_t binding_size(const NodeBindings& entry) {
	size_t size = sizeof(entry);
	for (const auto& edge : entry.edges)
		size += edge.ByteSizeLong() + sizeof(edge);
	for (const auto& reason : entry.reasons)
		size += sizeof(reason) + reason.size();
	return size;
}

struct Changes {
	std::set<EventKey> ids;
	std::set<ResourceKey> resources;
	bool global = false;

	void touch(const v1::Event& event) {
		ids.insert(key(event.id()));
		if (valid(event.actor()))
			resources.insert(key(event.actor()));
		for (const auto& resource : event.resources())
			resources.insert(key(resource));
		// These facts can affect a third event through group membership, a gate or a lifetime.
		global |= event.has_gap() || event.has_batch_membership() || event.has_device_stall() ||
		          event.has_coverage_manifest() || event.has_topology_binding() || event.has_storage_io() ||
		          event.has_transfer_segment() || event.has_collective() || event.has_group_membership() ||
		          event.has_lifecycle() ||
		          event.synchronization().action() == v1::Synchronization::CUDA_EVENT_COMPLETE ||
		          event.synchronization().action() == v1::Synchronization::CUDA_EVENT_GATE;
	}

	bool invalidates(const v1::Event& event) const {
		auto changed = [&](const v1::Identity& id) { return resources.contains(key(id)); };
		return ids.contains(key(event.id())) || changed(event.actor()) ||
		       std::ranges::any_of(event.resources(), changed) ||
		       std::ranges::any_of(event.wait().prerequisites(), changed) ||
		       std::ranges::any_of(event.dependencies(), [&](const auto& dep) {
			       return ids.contains(key(dep.prerequisite())) || ids.contains(key(dep.via_gate())) ||
			              changed(dep.resource());
		       });
	}
};

}  // namespace

bool GraphCache::prepare(const v1::WindowInput& input, const Window& window, const SolveBudget& budget) {
	reused = 0;
	if (window.incomplete_index || !window.gaps.empty() || !input.lifecycle_context().empty() ||
	    !input.sequence_context().empty() || static_cast<size_t>(input.events_size()) != window.events.size() ||
	    budget.interrupted()) {
		*this = {};
		return false;
	}
	if (input.tenant() != snapshot.tenant() || input.job_id() != snapshot.job_id() ||
	    key(input.target()) != key(snapshot.target()) || input.begin_ns() != snapshot.begin_ns() ||
	    input.end_ns() != snapshot.end_ns() ||
	    input.solver_policy().SerializeAsString() != snapshot.solver_policy().SerializeAsString() ||
	    bytes > budget.max_result_bytes) {
		*this = {};
	}
	if (!resolved.empty()) {
		Changes changes;
		std::set<EventKey> previous;
		for (const auto& old : snapshot.events()) {
			if (budget.interrupted())
				return false;
			previous.insert(key(old.id()));
			const auto* current = window.find_event(key(old.id()));
			if (current && current->SerializeAsString() == old.SerializeAsString())
				continue;
			changes.touch(old);
			if (current)
				changes.touch(*current);
		}
		for (const auto& [id, event] : window.events)
			if (!previous.contains(id))
				changes.touch(*event);
		if (changes.ids.empty())
			return true;
		if (changes.global)
			paths = {};
		std::erase_if(resolved, [&](const auto& pair) {
			auto* current = window.find_event({pair.first.first, pair.first.second});
			if (changes.global || !current || changes.invalidates(*current)) {
				bytes -= binding_size(pair.second);
				return true;
			}
			return false;
		});
	}
	snapshot = input;
	return true;
}

const NodeBindings* GraphCache::lookup(const v1::Event& event) {
	auto found = resolved.find({event.id().source_instance(), event.id().sequence()});
	if (found == resolved.end())
		return nullptr;
	++reused;
	return &found->second;
}

void GraphCache::remember(const v1::Event& event, const NodeBindings& bindings, size_t limit) {
	const auto size = binding_size(bindings);
	if (bytes <= limit && size <= limit - bytes) {
		resolved.emplace(OwnedKey{event.id().source_instance(), event.id().sequence()}, bindings);
		bytes += size;
	}
}

}  // namespace detail

IncrementalSolver::IncrementalSolver() = default;
IncrementalSolver::~IncrementalSolver() = default;

v1::Diagnosis IncrementalSolver::solve(const v1::WindowInput& input, const SolveBudget& budget) {
	if (!cache_)
		cache_ = std::make_unique<detail::GraphCache>();
	auto owned = std::move(cache_);
	auto report = detail::build(input, budget, owned.get()).diagnosis;
	if (!report.truncated() && report.status() != "FAILED" && report.status() != "CANCELLED")
		cache_ = std::move(owned);
	return report;
}

void IncrementalSolver::clear() noexcept {
	cache_.reset();
}

size_t IncrementalSolver::reused_nodes() const noexcept {
	return cache_ ? cache_->reused : 0;
}

}  // namespace etrace::causality
