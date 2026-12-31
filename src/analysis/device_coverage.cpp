#include "analysis/device_coverage.h"

#include <algorithm>

#include "causality/partition/collective_reduction.h"
#include "causality/solver_policy.h"
#include "causality/window.h"
#include "platform/digest.h"

namespace etrace::causality {

namespace {
void merge_slices_with_overlap(TimeSlices& slices, TimeSlices* overlap) {
	std::ranges::sort(slices);
	size_t count = 0;
	for (const auto& interval : slices) {
		if (interval.first >= interval.second)
			continue;
		if (count && interval.first <= slices[count - 1].second) {
			auto& stop = slices[count - 1].second;
			if (overlap && interval.first < stop)
				overlap->emplace_back(interval.first, std::min(stop, interval.second));
			stop = std::max(stop, interval.second);
		} else
			slices[count++] = interval;
	}
	slices.resize(count);
}
}  // namespace

void merge_slices(TimeSlices& slices) {
	merge_slices_with_overlap(slices, nullptr);
}

namespace {
bool owner_matches(const DeviceSource& config, const v1::ExecutionScope& scope, std::string_view session) {
	// The allocator verifier pins both the inventory digest and the Linux/CUPTI principal in this ID.
	const auto principal = scope.host_boot_id() + "\n" + std::to_string(scope.host_tgid()) + "\n" +
	                       std::to_string(scope.namespace_tgid()) + "\n" + std::to_string(scope.pid_namespace()) +
	                       "\n" + std::to_string(scope.process().generation()) + "\n" + std::string(session);
	return config.attestor.starts_with("owners-") && config.attestor.size() == 7 + 64 + 1 + 64 &&
	       config.attestor.ends_with("." + sha256_hex(principal));
}

bool apply_gaps(DeviceCoverage& coverage, const Window& window, std::string_view source) {
	if (!window.gaps.contains(source))
		return true;
	const auto found = window.localized_gaps.find(source);
	if (found == window.localized_gaps.end())
		return false;
	for (const auto* report : found->second) {
		const auto& gap = report->gap();
		const auto last = gap.last_time_ns();
		coverage.unknown.emplace_back(gap.first_time_ns(), last == INT64_MAX ? last : last + 1);
		coverage.proof.push_back(report);
	}
	coverage.partial_issue = "coverage_gap";
	return true;
}

std::string_view verify_stream(DeviceCoverage& coverage, CoverageStream& stream, const Window& window,
                               const SolveBudget& budget) {
	const auto& events = window.events;
	if (!stream.open)
		return "missing_start_manifest";
	if (!stream.close)
		return "missing_end_manifest";
	auto& begin = stream.open->coverage_manifest();
	auto& end = stream.close->coverage_manifest();
	if (begin.sampled() || end.sampled())
		return "sampled_activity";
	if (begin.dropped() || end.dropped())
		return "provider_loss";
	const auto& config = *stream.registration;
	if (begin.exclusive() != config.sharing.empty() || end.exclusive() != config.sharing.empty() ||
	    begin.sharing() != config.sharing || end.sharing() != config.sharing)
		return "unobserved_contexts";
	const std::set<std::string_view> classes(begin.classes().begin(), begin.classes().end());
	if (classes.empty() || classes.size() != static_cast<size_t>(begin.classes_size()) ||
	    begin.classes_size() != end.classes_size() ||
	    classes != std::set<std::string_view>(end.classes().begin(), end.classes().end()) ||
	    std::ranges::any_of(classes, [](auto c) { return c != "compute" && c != "copy" && c != "communication"; }))
		return "activity_class_conflict";
	std::erase_if(coverage.classes, [&](auto c) { return !classes.contains(c); });
	if (!apply_gaps(coverage, window, config.source) || !apply_gaps(coverage, window, config.attestor))
		return "coverage_gap";
	if (!begin.has_first_seq() || !begin.first_seq() || !end.has_event_count() || !end.has_last_seq() ||
	    !end.has_first_seq() || !end.has_watermark() || end.digest().empty())
		return "missing_manifest_fields";
	const auto a = time_range(stream.open->stamp());
	const auto b = time_range(stream.close->stamp());
	const auto w = time_range(end.watermark());
	if (!a || !b || !w)
		return "clock_unbounded";
	coverage.conflict = true;
	if (stream.open->id().sequence() >= stream.close->id().sequence() || a->earliest > w->latest ||
	    w->earliest > b->latest)
		return "clock_order_conflict";
	if (begin.first_seq() != end.first_seq() || end.last_seq() < begin.first_seq() - 1 ||
	    end.last_seq() - (begin.first_seq() - 1) != end.event_count())
		return "manifest_count_conflict";

	const auto ttl = config.heartbeat_ttl_ns;
	if (!ttl || stream.pulses.empty()) {
		coverage.conflict = false;
		return "missing_heartbeat";
	}
	if ((stream.open->contract_revision() || stream.close->contract_revision()) && end.event_count() &&
	    !begin.contexts_size())
		return "missing_context_completion";
	const auto first = begin.first_seq() - 1;
	const auto base = stream.segmented ? 0 : first;
	const auto expected = end.last_seq() - base;
	auto cursor = a->earliest;
	uint64_t reported = first, persisted = 0;
	const v1::ExecutionScope* owner = nullptr;
	const v1::ClockStamp* watermark = nullptr;
	std::string_view session;
	// Window::events is sorted by source and sequence. Sorting by timestamp would hide clock regressions.
	for (const auto* e : stream.pulses) {
		const auto& pulse = e->activity().coverage_heartbeat();
		const auto time = time_range(e->stamp());
		if (!time || pulse.epoch() != config.epoch || pulse.last_seq() < reported ||
		    pulse.event_count() != pulse.last_seq() - base || pulse.last_seq() > end.last_seq() ||
		    (!session.empty() && session != e->id().source_instance()) || e->host_id() != config.host ||
		    time->earliest < cursor || time->latest > b->latest)
			return "heartbeat_conflict";
		if (!pulse.has_agent_received() || !pulse.has_agent_persisted() ||
		    pulse.agent_persisted() > pulse.agent_received() || pulse.agent_persisted() < persisted ||
		    pulse.agent_received() != pulse.event_count())
			return "agent_watermark_conflict";
		persisted = pulse.agent_persisted();
		if (pulse.has_watermark()) {
			const auto& stamp = pulse.watermark();
			auto mark = time_range(stamp);
			if (!mark || mark->earliest < a->earliest || mark->earliest > time->latest ||
			    mark->earliest > w->latest || stamp.domain() != end.watermark().domain() ||
			    stamp.raw_ns() > end.watermark().raw_ns() ||
			    (watermark && (stamp.raw_ns() < watermark->raw_ns() ||
			                   stamp.normalized_ns() < watermark->normalized_ns() ||
			                   stamp.calibration_epoch() != watermark->calibration_epoch())))
				return "heartbeat_watermark_conflict";
			watermark = &stamp;
		} else if (watermark) {
			return "heartbeat_watermark_conflict";
		}
		if (pulse.dropped() || pulse.invalidated()) {
			coverage.conflict = false;
			return "provider_loss";
		}
		if ((owner && !same_process(*owner, e->execution_scope())) ||
		    (e->has_execution_scope() && key(e->execution_scope().device()) != key(begin.scope())) ||
		    (!e->has_execution_scope() && (!config.sharing.empty() || begin.contexts_size())))
			return "heartbeat_process_conflict";
		if (e->has_execution_scope())
			owner = &e->execution_scope();
		if (distance(cursor, time->latest) > ttl)
			coverage.expired.emplace_back(cursor, time->latest);
		cursor = time->earliest;
		reported = pulse.last_seq();
		session = e->id().source_instance();
		coverage.proof.push_back(e);
	}
	if (persisted != expected || !watermark) {
		coverage.conflict = false;
		return persisted != expected ? "agent_persistence_incomplete" : "missing_heartbeat_watermark";
	}
	if (distance(cursor, b->latest) > ttl)
		coverage.expired.emplace_back(cursor, b->latest);
	if (begin.contexts_size() != end.contexts_size() ||
	    !std::ranges::equal(begin.contexts(), end.contexts(), [](const auto& x, const auto& y) {
		    return x.id() == y.id() && key(x.completion()) == key(y.completion());
	    }))
		return "context_set_conflict";
	std::set<uint32_t> ids;
	std::set<ResourceKey> contexts;
	for (const auto& ctx : end.contexts()) {
		const auto sync = events.find(key(ctx.completion()));
		if (sync == events.end()) {
			coverage.conflict = false;
			return "missing_context_completion";
		}
		const auto& e = *sync->second;
		const auto finish = time_range(e.activity().end());
		if (!ctx.id() || !ids.insert(ctx.id()).second || e.host_id() != config.host ||
		    e.provider() != "etrace-cupti" || e.activity().activity_kind() != "cuda_sync" || !finish ||
		    finish->latest < w->earliest || finish->earliest > b->latest ||
		    (!session.empty() && session != e.id().source_instance()))
			return "context_completion_conflict";
		session = e.id().source_instance();
		const auto cookie = std::string(session) + ":" + std::to_string(ctx.id());
		auto found = std::ranges::find_if(e.resources(), [&](const auto& r) {
			return r.kind() == "cuda_context" && stable(r) && r.scope() == config.host &&
			       r.opaque_id() == cookie && r.generation() == 1;
		});
		if (found == e.resources().end() || !contexts.insert(key(*found)).second ||
		    !coverage.contexts.insert(key(*found)).second)
			return "context_identity_conflict";
		if (!e.has_execution_scope())
			return "missing_process_scope";
		if (!window.lifecycle_allows(e, *found))
			return "context_lifetime_conflict";
		if ((owner && !same_process(*owner, e.execution_scope())) ||
		    key(e.execution_scope().context()) != key(*found) ||
		    (e.execution_scope().has_device() && key(e.execution_scope().device()) != key(begin.scope())))
			return "context_process_conflict";
		owner = &e.execution_scope();
		coverage.proof.push_back(&e);
	}
	if (config.owner_begin_ns && (!owner || !owner_matches(config, *owner, session)))
		return "owner_process_conflict";
	if (!session.empty() && !apply_gaps(coverage, window, session)) {
		coverage.conflict = false;
		return "coverage_gap";
	}
	if ((!config.sharing.empty() && config.contexts.empty()) ||
	    (!config.contexts.empty() && (ids.size() != config.contexts.size() ||
	                                  ids != std::set<uint32_t>(config.contexts.begin(), config.contexts.end()))))
		return "context_set_conflict";
	coverage.proof.push_back(stream.open);
	coverage.proof.push_back(stream.close);
	std::string records;
	uint64_t count = 0;
	for (auto it = events.lower_bound({begin.source(), stream.segmented ? begin.first_seq() : 0});
	     it != events.end() && it->first.first == begin.source(); ++it) {
		if (budget.interrupted())
			return "coverage_interrupted";
		const auto& e = *it->second;
		if (stream.segmented && it->first.second > end.last_seq())
			break;
		if (it->first.second < begin.first_seq() || it->first.second > end.last_seq())
			return "manifest_range_conflict";
		if (it->first.second != begin.first_seq() + count) {
			coverage.conflict = false;
			return count ? "missing_activity_segment" : "missing_activity_head";
		}
		if (!e.has_activity() || e.provider() != "etrace-cupti" || e.host_id() != stream.open->host_id() ||
		    !has_resource(e, begin.scope()))
			return "activity_scope_conflict";
		const auto& scope = e.execution_scope();
		if (owner || e.has_execution_scope() || !config.sharing.empty()) {
			if (!owner || !same_process(*owner, scope) || !contexts.contains(key(scope.context())) ||
			    key(scope.device()) != key(begin.scope()))
				return "activity_context_conflict";
			if (!window.lifecycle_allows(e, scope.context()) ||
			    (scope.has_stream() && !window.lifecycle_allows(e, scope.stream())) ||
			    !window.lifecycle_allows(e, scope.device()))
				return "activity_lifetime_conflict";
			if (!config.physical_device.empty() &&
			    (scope.physical_device().opaque_id() != config.physical_device ||
			     scope.physical_device().generation() != config.physical_generation))
				return "physical_device_conflict";
		}
		auto from = time_range(e.stamp()), to = time_range(e.activity().end());
		if (!from || !to || !elapsed(e.stamp(), e.activity().end()) || from->earliest > to->latest ||
		    from->earliest < a->earliest || to->latest > w->latest)
			return "activity_clock_conflict";
		const auto& kind = e.activity().activity_kind();
		const auto activity_class = kind == "cuda_kernel"                            ? "compute"
		                            : kind == "cuda_memcpy" || kind == "cuda_memset" ? "copy"
		                                                                             : "communication";
		if (!classes.contains(activity_class))
			return "activity_class_conflict";
		if (kind == "cuda_nccl_kernel") {
			coverage.nccl_kernels.insert(key(e.id()));
			coverage.opaque.emplace_back(from->earliest, to->latest);
		} else if (kind == "cuda_kernel" || kind == "cuda_memcpy" || kind == "cuda_memset" ||
		           kind == "communication_progress") {
			coverage.work.emplace_back(from->earliest, to->latest);
			coverage.inner_work.emplace_back(from->latest, to->earliest);
			if (kind == "cuda_kernel") {
				coverage.compute.emplace_back(from->earliest, to->latest);
				coverage.inner_compute.emplace_back(from->latest, to->earliest);
			} else if (kind == "cuda_memcpy" || kind == "cuda_memset") {
				coverage.copy.emplace_back(from->earliest, to->latest);
				coverage.inner_copy.emplace_back(from->latest, to->earliest);
			}
		} else {
			coverage.conflict = false;
			return "unclassified_activity";
		}
		records += activity_record(e);
		++count;
	}
	if (count != end.event_count()) {
		coverage.conflict = false;
		return count ? "missing_activity_tail" : "missing_activity_source";
	}
	if (sha256_hex(records) != end.digest())
		return "manifest_digest_conflict";

	coverage.conflict = false;
	return {};
}

constexpr TimeSlices DeviceCoverage::* kCoverageSlices[] = {
        &DeviceCoverage::work,       &DeviceCoverage::inner_work,    &DeviceCoverage::opaque,
        &DeviceCoverage::compute,    &DeviceCoverage::inner_compute, &DeviceCoverage::copy,
        &DeviceCoverage::inner_copy, &DeviceCoverage::unknown,       &DeviceCoverage::expired};

bool merge_verified(DeviceCoverage& device, DeviceCoverage& source) {
	// An owner's material cannot mask work or remove a class before its own digest and counters match.
	for (const auto& context : source.contexts)
		if (!device.contexts.insert(context).second)
			return false;
	std::erase_if(device.classes, [&](auto name) { return !source.classes.contains(name); });
	device.proof.insert(device.proof.end(), source.proof.begin(), source.proof.end());
	device.nccl_kernels.merge(source.nccl_kernels);
	if (!source.partial_issue.empty())
		device.partial_issue = source.partial_issue;
	for (auto field : kCoverageSlices) {
		auto& spans = source.*field;
		auto& out = device.*field;
		if (out.empty())
			out.swap(spans);
		else
			out.insert(out.end(), spans.begin(), spans.end());
	}
	return true;
}
std::string_view verify_segments(DeviceCoverage& coverage, CoverageStream& stream, const Window& window,
                                 const SolveBudget& budget) {
	if (stream.markers.size() % 2 || stream.markers.size() > 128)
		return "manifest_frame_conflict";
	int64_t cursor = INT64_MIN;
	uint64_t last = 0;
	bool had_conflict = false;
	size_t heartbeat = 0;
	std::string_view session;
	const auto& source = stream.registration->source;
	auto activities = window.events.lower_bound({source, 0});
	for (size_t i = 0; i < stream.markers.size(); i += 2) {
		if (budget.interrupted())
			return "coverage_interrupted";
		CoverageStream frame;
		frame.registration = stream.registration;
		frame.segmented = true;
		frame.open = stream.markers[i];
		frame.close = stream.markers[i + 1];
		const auto& start = frame.open->coverage_manifest();
		const auto& finish = frame.close->coverage_manifest();
		auto from = time_range(frame.open->stamp()), to = time_range(frame.close->stamp());
		if (start.close_kind() != v1::CoverageManifest::OPEN ||
		    finish.close_kind() != v1::CoverageManifest::NATURAL_COMPLETION || !from || !to ||
		    from->earliest < cursor || to->earliest <= from->latest || !start.first_seq() ||
		    start.first_seq() <= last || !finish.has_last_seq() || finish.last_seq() < start.first_seq() - 1)
			return "manifest_frame_conflict";
		last = finish.last_seq();
		cursor = to->latest;
		while (activities != window.events.end() && activities->first.first == source &&
		       activities->first.second <= last) {
			const auto& e = *activities->second;
			auto begin = time_range(e.stamp()), end = time_range(e.activity().end());
			if (activities->first.second < start.first_seq() || !begin || !end ||
			    begin->earliest < from->earliest || end->latest > to->latest)
				return "activity_frame_conflict";
			++activities;
		}
		while (heartbeat < stream.pulses.size()) {
			const auto* pulse = stream.pulses[heartbeat];
			const auto when = time_range(pulse->stamp());
			if (!when || when->earliest < from->earliest ||
			    (!session.empty() && session != pulse->id().source_instance()))
				return "heartbeat_frame_conflict";
			if (when->earliest > to->latest)
				break;
			session = pulse->id().source_instance();
			frame.pulses.push_back(pulse);
			++heartbeat;
		}
		DeviceCoverage part;
		auto issue = verify_stream(part, frame, window, budget);
		if (!issue.empty()) {
			coverage.partial_issue = issue;
			had_conflict |= part.conflict;
			continue;
		}
		const auto watermark = time_range(finish.watermark())->earliest;
		if (watermark <= from->latest)
			continue;
		if (stream.sealed.empty())
			stream.open = frame.open;
		else
			coverage.unknown.emplace_back(
			        time_range(stream.close->coverage_manifest().watermark())->earliest, from->latest);
		stream.close = frame.close;
		stream.sealed.emplace(std::make_pair(key(frame.open->id()), key(frame.close->id())),
		                      TimeSlice{from->latest, watermark});
		coverage.contexts.merge(part.contexts);
		part.contexts.clear();
		merge_verified(coverage, part);
	}
	if (heartbeat != stream.pulses.size() ||
	    (activities != window.events.end() && activities->first.first == source))
		return "manifest_frame_conflict";
	if (stream.sealed.empty()) {
		coverage.conflict = had_conflict;
		return "missing_verified_frame";
	}
	return {};
}

using DeviceIndex = std::map<ResourceKey, DeviceCoverage>;
using CoveragePage = std::vector<DeviceCoverage*>;

void register_owner(DeviceIndex& devices, CoveragePage& page, const DeviceSource& cfg) {
	auto& d =
	        devices[{cfg.physical_device.empty() ? "gpu" : "gpu_partition", cfg.host, cfg.device, cfg.generation}];
	if (d.streams.empty()) {
		page.push_back(&d);
	} else {
		const auto& first = *d.streams.begin()->second.registration;
		if (cfg.sharing.empty() || cfg.sharing != first.sharing ||
		    bool(cfg.owner_begin_ns) != bool(first.owner_begin_ns) ||
		    cfg.physical_device != first.physical_device ||
		    cfg.physical_generation != first.physical_generation)
			d.conflict = true;
	}
	auto& stream = d.streams[cfg.source];
	if (stream.registration || ((cfg.owner_begin_ns || cfg.owner_end_ns) &&
	                            (!cfg.owner_begin_ns || cfg.owner_end_ns <= cfg.owner_begin_ns ||
	                             cfg.owner_end_ns > INT64_MAX || cfg.sharing.empty())))
		d.conflict = true;
	stream.registration = &cfg;
}

void route_evidence(DeviceIndex& devices, const Window& window) {
	for (const auto& [id, event] : window.events) {
		if (window.interrupted())
			return;
		if (event->has_coverage_manifest()) {
			const auto& manifest = event->coverage_manifest();
			auto match = devices.find(key(manifest.scope()));
			if (match == devices.end())
				continue;
			auto& d = match->second;
			auto source = d.streams.find(manifest.source());
			if (source == d.streams.end() || source->second.registration->attestor != id.first ||
			    source->second.registration->epoch != manifest.epoch()) {
				d.conflict = true;
				continue;
			}
			auto& stream = source->second;
			auto& marker = manifest.close_kind() == v1::CoverageManifest::OPEN ? stream.open : stream.close;
			if (stream.markers.size() >= 128)
				d.conflict = true;
			else
				stream.markers.push_back(event);
			if (marker)
				stream.segmented = true;
			marker = event;
		} else if (event->has_activity() || event->has_lifecycle()) {
			const bool partition = std::ranges::any_of(
			        event->resources(), [](const auto& r) { return r.kind() == "gpu_partition"; });
			for (const auto& r : event->resources()) {
				if (partition && r.kind() == "gpu")
					continue;
				auto match = devices.find(key(r));
				if (match == devices.end())
					continue;
				auto& d = match->second;
				if (event->activity().has_coverage_heartbeat()) {
					auto it = d.streams.find(event->activity().coverage_heartbeat().source());
					if (it != d.streams.end() && !r.partial())
						it->second.pulses.push_back(event);
					else
						d.conflict = true;
				} else if (event->has_lifecycle() || r.partial() || !d.streams.contains(id.first))
					d.conflict = true;
			}
			if (event->has_lifecycle()) {
				auto match = devices.find(key(event->lifecycle().resource()));
				if (match != devices.end())
					match->second.conflict = true;
			}
		}
	}
}

void verify_page(const CoveragePage& page, const v1::WindowInput& input, const Window& window,
                 const SolveBudget& budget) {
	for (auto* device : page) {
		if (budget.interrupted())
			return;
		auto& d = *device;
		if (d.conflict) {
			d.issue = "device_scope_conflict";
			continue;
		}
		TimeSlices demands;
		for (auto& [source, stream] : d.streams) {
			const auto& cfg = *stream.registration;
			const auto begin = static_cast<int64_t>(cfg.owner_begin_ns);
			const auto stop = static_cast<int64_t>(cfg.owner_end_ns);
			if (cfg.owner_begin_ns)
				demands.emplace_back(begin, stop);
			DeviceCoverage staged;
			auto issue = stream.segmented ? verify_segments(staged, stream, window, budget)
			                              : verify_stream(staged, stream, window, budget);
			if (!issue.empty()) {
				if (!cfg.owner_begin_ns || budget.interrupted()) {
					d.conflict = staged.conflict;
					d.issue = issue;
					break;
				}
				d.unknown.emplace_back(begin, stop);
				d.partial_issue = issue;
				d.conflict |= staged.conflict;
				continue;
			}
			if (!merge_verified(d, staged)) {
				d.conflict = true;
				d.issue = "context_identity_conflict";
				break;
			}
			stream.verified = true;
			if (cfg.owner_begin_ns) {
				const auto opened = time_range(stream.open->stamp())->latest;
				const auto closed = time_range(stream.close->coverage_manifest().watermark())->earliest;
				d.unknown.emplace_back(begin, std::min(stop, opened));
				d.unknown.emplace_back(std::max(begin, closed), stop);
			}
		}
		if (d.conflict && d.issue.empty()) {
			if (d.proof.empty())
				d.issue = d.partial_issue;
			else
				d.conflict = false;
		}
		if (!demands.empty()) {
			merge_slices(demands);
			auto cursor = input.begin_ns();
			for (auto [first, last] : demands) {
				d.unknown.emplace_back(cursor, first);
				cursor = last;
			}
			d.unknown.emplace_back(cursor, input.end_ns());
		}
		for (auto field : kCoverageSlices)
			merge_slices_with_overlap(d.*field,
			                          field == &DeviceCoverage::opaque ? &d.concurrent_nccl : nullptr);
		merge_slices(d.concurrent_nccl);
	}
}
}  // namespace

std::map<ResourceKey, DeviceCoverage> verify_device_coverage(const v1::WindowInput& input, const Window& window,
                                                             const SolveBudget& budget) {
	if (budget.device_sources.empty() || budget.interrupted())
		return {};
	DeviceIndex devices;
	// Entries stay in the same map through verification. A page owns every context of its physical devices.
	std::vector<CoveragePage> pages;
	if (budget.device_sources.size() > kDeviceSourceLimit) {
		const auto layout = partition::partition_inventory(budget.device_sources, budget);
		if (layout.status != partition::Status::ok)
			return {};
		for (const auto& indices : layout.pages) {
			auto& page = pages.emplace_back();
			for (auto i : indices) {
				const auto& cfg = budget.device_sources[i];
				if (cfg.job == input.job_id())
					register_owner(devices, page, cfg);
			}
		}
	} else {
		auto& page = pages.emplace_back();
		for (const auto& cfg : budget.device_sources)
			if (cfg.job == input.job_id())
				register_owner(devices, page, cfg);
	}
	if (!devices.empty())
		route_evidence(devices, window);
	for (const auto& page : pages) {
		verify_page(page, input, window, budget);
		if (budget.interrupted())
			return {};
	}
	return devices;
}
}  // namespace etrace::causality
