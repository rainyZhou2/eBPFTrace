#include "causality/window.h"

#include <google/protobuf/io/coded_stream.h>
#include <algorithm>

namespace etrace::causality {
namespace {

bool ordered_before(const v1::Event& a, const v1::ClockStamp& at, const v1::Event& b) {
	if (comparable(a, at, b, start(b))) {
		return at.raw_ns() <= start(b).raw_ns();
	}
	auto earliest = time_range(at);
	auto latest = time_range(start(b));
	return earliest && latest && earliest->latest <= latest->earliest;
}

bool exceeds_budget(const v1::WindowInput& input, const SolveBudget& budget) {
	if (static_cast<size_t>(input.events_size()) > budget.max_events)
		return true;
	size_t remaining = budget.max_input_bytes;
	for (const auto& event : input.events()) {
		const size_t bytes = event.ByteSizeLong();
		if (bytes > remaining || budget.interrupted())
			return true;
		remaining -= bytes;
	}
	return false;
}

using Selection = std::map<EventKey, const v1::Event*>;

void collect_resources(const v1::Event& event, std::set<ResourceKey>& resources) {
	if (valid(event.actor()))
		resources.insert(key(event.actor()));
	for (const auto& resource : event.resources())
		resources.insert(key(resource));
	for (const auto& resource : event.wait().prerequisites())
		resources.insert(key(resource));
}

// The input may already be resident in a replay caller. Never build an index proportional
// to an oversized window. Prefer explicit predecessors, then local resource neighbours.
Selection select_local(const v1::WindowInput& input, const SolveBudget& budget, v1::Diagnosis& out) {
	Selection selected;
	size_t remaining = budget.max_input_bytes;
	std::set<EventKey> pending{key(input.target())};
	std::set<ResourceKey> resources;
	auto include = [&](const v1::Event& event) {
		const auto size = event.ByteSizeLong();
		if (selected.size() >= budget.max_events || size > remaining) {
			mark_boundary(out, event.id(), "event_budget_exhausted");
			return false;
		}
		if (selected.emplace(key(event.id()), &event).second)
			remaining -= size;
		return true;
	};
	// Limit full passes even for an adversarial reverse-ordered chain.
	constexpr size_t max_passes = 8;
	for (size_t pass = 0; pass < max_passes && !pending.empty(); ++pass) {
		std::set<EventKey> next;
		for (const auto& event : input.events()) {
			if (pending.empty())
				break;
			if (budget.interrupted())
				return {};
			if (!pending.erase(key(event.id())) || !include(event) || !valid(event))
				continue;
			collect_resources(event, resources);
			for (const auto& binding : event.dependencies()) {
				for (const auto* id : {&binding.prerequisite(), &binding.via_gate()}) {
					if (valid(*id) && !selected.contains(key(*id)) &&
					    next.size() < budget.max_events)
						next.insert(key(*id));
				}
			}
		}
		pending = std::move(next);
		if (selected.size() == budget.max_events || !remaining)
			return selected;
	}
	for (const auto& event : input.events()) {
		if (budget.interrupted())
			return {};
		if (selected.contains(key(event.id())) || !valid(event.id()) || event.resources_size() > 32)
			continue;
		if (!resources.contains(key(event.actor())) &&
		    !std::ranges::any_of(event.resources(),
		                         [&](const auto& id) { return resources.contains(key(id)); }))
			continue;
		if (!include(event) || selected.size() >= budget.max_events)
			break;
	}
	return selected;
}

}  // namespace

void mark_boundary(v1::Diagnosis& out, const v1::EventId& id, std::string_view reason) {
	out.set_truncated(true);
	if (out.boundaries_size() >= 64)
		return;
	auto* boundary = out.add_boundaries();
	if (valid(id))
		*boundary->mutable_event() = id;
	boundary->set_reason(std::string(reason));
}

Window::Window(const v1::WindowInput& input, const SolveBudget& budget, v1::Diagnosis& diagnosis)
    : probe_rotation_seed(input.solver_policy().probe_rotation_seed()),
      budget_(budget),
      begin_ns_(input.begin_ns()),
      end_ns_(input.end_ns()) {
	auto& coverage = *diagnosis.mutable_coverage();
	const bool oversized = exceeds_budget(input, budget);
	externally_sliced = input.truncated() || input.targeted_slice();
	incomplete_candidates = externally_sliced;
	incomplete_index = oversized || incomplete_candidates;
	if (incomplete_index)
		mark_boundary(diagnosis, input.target(),
		              oversized ? "input_budget_exhausted" : "incomplete_input_slice");
	const auto selected = oversized ? select_local(input, budget, diagnosis) : Selection{};
	std::set<std::string_view> selected_sources;
	std::set<ResourceKey> resources;
	for (const auto& [id, event] : selected) {
		selected_sources.insert(id.first);
		if (valid(*event))
			collect_resources(*event, resources);
	}

	std::set<EventKey> conflicts;
	std::map<std::string_view, const v1::ExecutionScope*> source_processes;
	std::map<std::string_view, std::pair<std::string_view, std::string_view>> sources;
	size_t remaining = budget.max_input_bytes;
	auto reject = [&](const v1::Event& event) {
		coverage.set_rejected_events(coverage.rejected_events() + 1);
		if (valid(event.id()))
			gaps.insert(event.id().source_instance());
	};
	for (const auto& event : input.events()) {
		if (budget.interrupted())
			return;
		const auto id = key(event.id());
		if (event.has_topology_binding()) {
			const auto& b = event.topology_binding();
			if (b.valid_from_ns() >= input.end_ns() || b.valid_until_ns() <= input.begin_ns() ||
			    b.observed_at_ns() > input.input_cutoff_ns())
				continue;
		}
		if (oversized && !selected.contains(id)) {
			if (event.job_id() != input.job_id())
				continue;
			for (const auto& r : event.resources()) {
				if (r.kind() == "bio" && resources.contains(key(r)))
					omitted_bios_.insert(key(r));
			}
			if (event.has_collective() || event.has_group_membership() ||
			    resources.contains(key(event.actor())) ||
			    std::ranges::any_of(event.resources(),
			                        [&](const auto& r) { return resources.contains(key(r)); }))
				incomplete_candidates = true;
			if (event.has_gap()) {
				const auto& affected = event.gap().affected_source();
				if (selected_sources.contains(affected))
					gaps.insert(affected);
				if (selected_sources.contains(id.first))
					gaps.insert(id.first);
			}
			if (event.has_lifecycle() && resources.contains(key(event.lifecycle().resource())))
				record_lifecycle(event);
			continue;
		}
		const bool reported_loss =
		        event.has_gap() && event.gap().has_first_time_ns() && event.gap().has_last_time_ns() &&
		        event.gap().first_time_ns() < input.end_ns() && event.gap().last_time_ns() >= input.begin_ns();
		if (!valid(event) || event.job_id() != input.job_id() ||
		    (!reported_loss && !event.has_topology_binding() && !event.has_group_membership() &&
		     event.stamp().has_normalized_ns() &&
		     ((event.stamp().normalized_ns() < input.begin_ns() &&
		       (!end(event) || !end(event)->has_normalized_ns() ||
		        end(event)->normalized_ns() <= input.begin_ns())) ||
		      event.stamp().normalized_ns() >= input.end_ns()))) {
			reject(event);
			continue;
		}
		const auto fingerprint =
		        std::pair<std::string_view, std::string_view>(event.host_id(), event.provider());
		// Linux probes multiplex tasks. A single SDK session belongs to one process and PID namespace.
		if (event.has_execution_scope() && event.provider() != "etrace-linux") {
			const auto& scope = event.execution_scope();
			const auto [owner, inserted] = source_processes.try_emplace(id.first, &scope);
			if (!inserted && !same_process(*owner->second, scope))
				gaps.insert(id.first);
		}
		auto [source, new_source] = sources.try_emplace(id.first, fingerprint);
		if (!new_source && source->second != fingerprint)
			gaps.insert(id.first);
		if (conflicts.contains(id))
			continue;
		auto [position, inserted] = events.try_emplace(id, &event);
		if (!inserted) {
			if (position->second->SerializeAsString() == event.SerializeAsString()) {
				coverage.set_duplicate_events(coverage.duplicate_events() + 1);
			} else {
				conflicts.insert(id);
				events.erase(position);
				gaps.insert(id.first);
			}
		} else if (const size_t bytes = event.ByteSizeLong(); bytes > remaining) {
			events.erase(position);
			reject(event);
			mark_boundary(diagnosis, event.id(), "input_budget_exhausted");
			incomplete_candidates = true;
		} else {
			remaining -= bytes;
		}
	}

	std::set<EventKey> outside;
	for (const auto& e : input.sequence_context()) {
		if (budget.interrupted())
			return;
		if (outside.size() >= 512 || e.ByteSizeLong() > remaining ||
		    events.size() + outside.size() >= budget.max_events) {
			mark_boundary(diagnosis, input.target(), "sequence_context_budget_exhausted");
			outside.clear();
			incomplete_index = true;
			break;
		}
		remaining -= e.ByteSizeLong();
		const auto source = sources.find(e.id().source_instance());
		if (!valid(e) || e.has_gap() || e.job_id() != input.job_id() || source == sources.end() ||
		    source->second.first != e.host_id() || source->second.second != e.provider() ||
		    !e.stamp().has_normalized_ns() ||
		    (e.stamp().normalized_ns() >= input.begin_ns() && e.stamp().normalized_ns() < input.end_ns()) ||
		    !outside.insert(key(e.id())).second)
			gaps.insert(e.id().source_instance());
	}
	indexed_units = events.size() + outside.size();
	for (const auto& [id, event] : events) {
		if (!event->has_group_membership())
			continue;
		const auto mappings = static_cast<size_t>(event->group_membership().mappings_size());
		if (indexed_units > budget.max_events || mappings > budget.max_events - indexed_units) {
			mark_boundary(diagnosis, event->id(), "membership_budget_exhausted");
			incomplete_index = incomplete_candidates = true;
			break;
		}
		indexed_units += mappings;
		memberships.add(*event);
	}
	memberships.verify();
	std::vector<const v1::Event*> bindings;
	EventKey previous{};
	for (const auto& [id, event] : events) {
		if (budget.interrupted())
			return;
		if (previous.first == id.first && id.second - previous.second > 1) {
			for (auto seq = previous.second + 1; seq < id.second; ++seq)
				if (!outside.contains({id.first, seq})) {
					gaps.insert(id.first);
					break;
				}
		}
		previous = id;
		if (event->has_collective())
			collectives.add(*event, memberships);
		if (valid(event->actor()))
			resource_index_[key(event->actor())].push_back(event);
		for (const auto& res : event->resources())
			resource_index_[key(res)].push_back(event);
		if (event->has_lifecycle())
			record_lifecycle(*event);
		if (event->has_topology_binding())
			bindings.push_back(event);
		if (!event->has_gap())
			continue;
		const auto& gap = event->gap();
		const std::string_view source =
		        gap.affected_source().empty() ? id.first : std::string_view(gap.affected_source());
		if (gap.has_first_time_ns() && gap.has_last_time_ns() && gap.first_time_ns() <= gap.last_time_ns())
			localized_gaps[source].push_back(event);
		else
			gaps.insert(source);
		if (source != id.first)
			gaps.insert(id.first);
	}
	std::set<EventKey> context_ids;
	for (const auto& anchor : input.lifecycle_context()) {
		if (budget.interrupted())
			return;
		if (anchor.ByteSizeLong() > remaining || indexed_units + context_ids.size() >= budget.max_events) {
			mark_boundary(diagnosis, anchor.id(), "lifecycle_context_budget_exhausted");
			incomplete_index = true;
			lifecycle_incomplete_ = true;
			break;
		}
		remaining -= anchor.ByteSizeLong();
		if (anchor.job_id() != input.job_id() || !anchor.has_lifecycle() || !valid(anchor) ||
		    !time_range(start(anchor)) || events.contains(key(anchor.id())) ||
		    !context_ids.insert(key(anchor.id())).second) {
			reject(anchor);
			lifecycle_incomplete_ = true;
			continue;
		}
		record_lifecycle(anchor);
	}
	// A bounded report cannot narrow a sequence hole, rejected context or identity conflict.
	for (auto it = localized_gaps.begin(); it != localized_gaps.end();) {
		if (!gaps.insert(it->first).second)
			it = localized_gaps.erase(it);
		else
			++it;
	}
	for (const auto* binding : bindings) {
		if (budget.interrupted())
			return;
		topology.add(*binding, gaps.contains(binding->id().source_instance()));
	}
	indexed_units += context_ids.size();
	coverage.set_accepted_events(static_cast<uint32_t>(events.size()));
	coverage.set_conflicting_ids(static_cast<uint32_t>(conflicts.size()));
	coverage.set_sources_with_gaps(static_cast<uint32_t>(gaps.size()));
}

bool Window::scan_candidates(size_t count) const {
	if (stopped())
		return false;
	if (count > scans_left()) {
		limit_reason_ = "candidate_scan_budget_exhausted";
		return false;
	}
	candidate_scans_ += count;
	return true;
}

size_t witness_size(int field, const google::protobuf::MessageLite& message) {
	using google::protobuf::io::CodedOutputStream;
	const auto bytes = message.ByteSizeLong();
	return CodedOutputStream::VarintSize32(static_cast<uint32_t>(field) << 3) +
	       CodedOutputStream::VarintSize64(bytes) + bytes;
}

bool Window::admit_witness(int field, const google::protobuf::MessageLite& message) const {
	if (interrupted())
		return false;
	const auto bytes = witness_size(field, message);
	if (bytes > budget_.witness_limit() - witness_bytes_) {
		if (limit_reason_.empty())
			limit_reason_ = "witness_byte_budget_exhausted";
		return false;
	}
	witness_bytes_ += bytes;
	return true;
}

void Window::record_lifecycle(const v1::Event& event) {
	const auto& lifecycle = event.lifecycle();
	auto& lifetime = lifetimes_[key(lifecycle.resource())];
	const v1::Event** endpoint = nullptr;
	if (lifecycle.action() == v1::ResourceLifecycle::CREATE)
		endpoint = &lifetime.create;
	else if (lifecycle.action() == v1::ResourceLifecycle::DESTROY)
		endpoint = &lifetime.destroy;
	if (!endpoint || *endpoint || !stable(lifecycle.resource()) || !valid(event))
		lifetime.conflict = true;
	else
		*endpoint = &event;
}

bool Window::contains_interval(const v1::Event& event) const {
	const auto begin = time_range(start(event));
	const auto finish = time_range(dependency_time(event, true));
	return begin && finish && begin->earliest >= begin_ns_ && begin->latest < end_ns_ &&
	       begin->earliest <= finish->latest && finish->latest <= end_ns_;
}

bool Window::unique_bio_pair(const ResourceKey& resource) const {
	const auto found = resource_index_.find(resource);
	return !omitted_bios_.contains(resource) && found != resource_index_.end() && found->second.size() == 2;
}

const v1::Event* Window::find_event(const EventKey& id) const {
	auto it = events.find(id);
	return it == events.end() ? nullptr : it->second;
}

std::span<const v1::Event* const> Window::events_for_resource(const ResourceKey& resource) const {
	auto it = resource_index_.find(resource);
	if (it == resource_index_.end())
		return {};
	return it->second;
}

bool Window::collective_binds(const v1::Event& before, const v1::Event& after, const v1::Identity& resource) const {
	if (resource.kind() == "operation_bridge") {
		if (events_for_resource(key(resource)).size() != 2 || incomplete_index)
			return false;
		for (auto* event : {&before, &after}) {
			const auto* m = memberships.find(event->collective());
			if (!m || std::ranges::any_of(m->chunks, [&](const auto& chunk) {
				    return gaps.contains(chunk.second->id().source_instance());
			    }))
				return false;
		}
		return collectives.bridge(before, after, resource, budget_.trusted_memberships);
	}
	return collectives.binds(before, after, resource);
}

bool Window::lifecycle_allows(const v1::Event& event, const v1::Identity& resource) const {
	if (lifecycle_incomplete_)
		return false;
	auto position = lifetimes_.find(key(resource));
	if (position == lifetimes_.end()) {
		return true;
	}
	const auto& lifetime = position->second;
	const bool job_permit = (resource.kind() == "exclusive_lease" || resource.kind() == "exclusive_slot") &&
	                        stable(resource) && resource.scope() == event.job_id();
	auto known = [&](const v1::Event* anchor) {
		return !anchor ||
		       (!gaps.contains(anchor->id().source_instance()) &&
		        (job_permit ? anchor->job_id() == event.job_id() : anchor->host_id() == event.host_id()));
	};
	return !lifetime.conflict && known(lifetime.create) && known(lifetime.destroy) &&
	       (!lifetime.create || ordered_before(*lifetime.create, start(*lifetime.create), event)) &&
	       (!lifetime.destroy || ordered_before(event, dependency_time(event, true), *lifetime.destroy)) &&
	       (!lifetime.create || !lifetime.destroy ||
	        ordered_before(*lifetime.create, start(*lifetime.create), *lifetime.destroy));
}

}  // namespace etrace::causality
