#include "causality/window.h"

#include <limits>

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

}  // namespace

Window::Window(const v1::WindowInput& input, const SolveBudget& budget, v1::Diagnosis& diagnosis) {
	auto& coverage = *diagnosis.mutable_coverage();
	size_t bytes = 0;
	std::set<EventKey> conflicts;
	std::map<std::string_view, std::pair<std::string_view, std::string_view>> sources;
	const auto& rows = input.events();
	if (input.truncated() || static_cast<size_t>(rows.size()) > budget.max_events) {
		diagnosis.set_truncated(true);
		return;
	}
	for (const auto& event : rows) {
		const auto size = event.ByteSizeLong();
		if (size > budget.max_input_bytes - bytes) {
			diagnosis.set_truncated(true);
			events.clear();
			return;
		}
		bytes += size;
		if (!valid(event) || event.job_id() != input.job_id() ||
		    (event.stamp().has_normalized_ns() && (event.stamp().normalized_ns() < input.begin_ns() ||
		                                           event.stamp().normalized_ns() >= input.end_ns()))) {
			coverage.set_rejected_events(coverage.rejected_events() + 1);
			if (valid(event.id())) {
				gaps.insert(event.id().source_instance());
			}
			continue;
		}
		auto id = key(event.id());
		const auto fingerprint =
		        std::pair<std::string_view, std::string_view>(event.host_id(), event.provider());
		auto [source, new_source] = sources.emplace(id.first, fingerprint);
		if (!new_source && source->second != fingerprint) {
			gaps.insert(id.first);
		}
		if (conflicts.contains(id)) {
			continue;
		}
		auto [position, inserted] = events.emplace(id, &event);
		if (!inserted) {
			if (position->second->SerializeAsString() == event.SerializeAsString()) {
				coverage.set_duplicate_events(coverage.duplicate_events() + 1);
			} else {
				conflicts.insert(id);
				events.erase(position);
				gaps.insert(id.first);
			}
		}
	}

	EventKey previous{};
	for (const auto& [id, event] : events) {
		if ((previous.first == id.first && id.second - previous.second > 1) || event->has_gap()) {
			gaps.insert(id.first);
		}
		previous = id;
		if (event->has_collective()) {
			collectives.add(*event);
		}
		if (valid(event->actor())) {
			resource_index_[key(event->actor())].push_back(event);
		}
		for (const auto& res : event->resources()) {
			if (valid(res)) {
				resource_index_[key(res)].push_back(event);
			}
		}
		if (!event->has_lifecycle()) {
			continue;
		}
		const auto& lifecycle = event->lifecycle();
		auto& lifetime = lifetimes_[key(lifecycle.resource())];
		const v1::Event** endpoint = nullptr;
		if (lifecycle.action() == v1::ResourceLifecycle::CREATE) {
			endpoint = &lifetime.create;
		} else if (lifecycle.action() == v1::ResourceLifecycle::DESTROY) {
			endpoint = &lifetime.destroy;
		}
		if (!endpoint || *endpoint || !stable(lifecycle.resource())) {
			lifetime.conflict = true;
		} else {
			*endpoint = event;
		}
	}
	coverage.set_accepted_events(static_cast<uint32_t>(events.size()));
	coverage.set_conflicting_ids(static_cast<uint32_t>(conflicts.size()));
	coverage.set_sources_with_gaps(static_cast<uint32_t>(gaps.size()));
}

const v1::Event* Window::find_event(const EventKey& id) const {
	auto it = events.find(id);
	return it == events.end() ? nullptr : it->second;
}

std::vector<const v1::Event*> Window::events_for_resource(const ResourceKey& resource) const {
	auto it = resource_index_.find(resource);
	return it == resource_index_.end() ? std::vector<const v1::Event*>{} : it->second;
}

bool Window::collective_binds(const v1::Event& before, const v1::Event& after, const v1::Identity& resource) const {
	return collectives.binds(before, after, resource);
}

bool Window::lifecycle_allows(const v1::Event& event, const v1::Identity& resource) const {
	auto position = lifetimes_.find(key(resource));
	if (position == lifetimes_.end()) {
		return true;
	}
	const auto& lifetime = position->second;
	auto known = [&](const v1::Event* anchor) {
		return !anchor ||
		       (!gaps.contains(anchor->id().source_instance()) && anchor->host_id() == event.host_id());
	};
	return !lifetime.conflict && known(lifetime.create) && known(lifetime.destroy) &&
	       (!lifetime.create || ordered_before(*lifetime.create, start(*lifetime.create), event)) &&
	       (!lifetime.destroy || ordered_before(event, dependency_time(event, true), *lifetime.destroy)) &&
	       (!lifetime.create || !lifetime.destroy ||
	        ordered_before(*lifetime.create, start(*lifetime.create), *lifetime.destroy));
}

}  // namespace etrace::causality
