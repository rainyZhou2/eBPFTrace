#include "analysis/device_coverage.h"

#include <algorithm>

#include "platform/digest.h"

namespace etrace::causality {

void merge_slices(TimeSlices& slices) {
	std::ranges::sort(slices);
	size_t count = 0;
	for (const auto& interval : slices) {
		if (interval.first >= interval.second)
			continue;
		if (count && interval.first <= slices[count - 1].second)
			slices[count - 1].second = std::max(slices[count - 1].second, interval.second);
		else
			slices[count++] = interval;
	}
	slices.resize(count);
}

namespace {
using Events = std::map<EventKey, const v1::Event*>;

std::string_view verify_stream(DeviceCoverage& coverage, CoverageStream& stream, const Events& events,
                               const SolveBudget& budget) {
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
	for (auto* m : {&begin, &end}) {
		if (std::set<std::string>(m->classes().begin(), m->classes().end()) !=
		    std::set<std::string>{"compute", "copy", "communication"})
			return "incomplete_activity_classes";
	}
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
	auto cursor = a->earliest;
	std::ranges::sort(stream.pulses, {}, [](const auto* e) { return e->stamp().normalized_ns(); });
	uint64_t reported = 0, persisted = 0;
	bool counted = false;
	std::string_view session;
	for (const auto* e : stream.pulses) {
		const auto& pulse = e->activity().coverage_heartbeat();
		const auto time = time_range(e->stamp());
		if (!time || pulse.epoch() != config.epoch || pulse.last_seq() < reported ||
		    pulse.event_count() != pulse.last_seq() || pulse.last_seq() > end.last_seq() ||
		    (!session.empty() && session != e->id().source_instance()) || e->host_id() != config.host ||
		    time->latest < a->earliest || time->earliest > b->latest)
			return "heartbeat_conflict";
		if (pulse.has_agent_received() != pulse.has_agent_persisted() ||
		    (counted && !pulse.has_agent_received()) ||
		    (pulse.has_agent_received() &&
		     (pulse.agent_persisted() > pulse.agent_received() || pulse.agent_persisted() < persisted ||
		      pulse.agent_received() != pulse.event_count())))
			return "agent_watermark_conflict";
		counted = pulse.has_agent_received();
		persisted = pulse.agent_persisted();
		if (pulse.has_watermark()) {
			auto mark = time_range(pulse.watermark());
			if (!mark || mark->earliest > time->latest || mark->earliest > w->latest)
				return "heartbeat_watermark_conflict";
		}
		if (pulse.dropped() || pulse.invalidated()) {
			coverage.conflict = false;
			return "provider_loss";
		}
		if (ttl && time->latest > cursor && distance(cursor, time->latest) > ttl) {
			coverage.conflict = false;
			return "heartbeat_expired";
		}
		cursor = time->earliest;
		reported = pulse.last_seq();
		session = e->id().source_instance();
		coverage.proof.push_back(e);
	}
	if (ttl && (stream.pulses.empty() || (b->latest > cursor && distance(cursor, b->latest) > ttl))) {
		coverage.conflict = false;
		return stream.pulses.empty() ? "missing_heartbeat" : "heartbeat_expired";
	}
	if (begin.contexts_size() != end.contexts_size() ||
	    !std::ranges::equal(begin.contexts(), end.contexts(), [](const auto& x, const auto& y) {
		    return x.id() == y.id() && key(x.completion()) == key(y.completion());
	    }))
		return "context_set_conflict";
	std::set<uint32_t> ids;
	std::set<ResourceKey> contexts;
	const v1::ExecutionScope* owner = nullptr;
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
		if (!config.sharing.empty() && !e.has_execution_scope())
			return "missing_process_scope";
		if (e.has_execution_scope()) {
			if (owner && (key(owner->process()) != key(e.execution_scope().process()) ||
			              owner->host_boot_id() != e.execution_scope().host_boot_id()))
				return "context_process_conflict";
			owner = &e.execution_scope();
		}
		coverage.proof.push_back(&e);
	}
	if ((!config.sharing.empty() && config.contexts.empty()) ||
	    (!config.contexts.empty() && (ids.size() != config.contexts.size() ||
	                                  ids != std::set<uint32_t>(config.contexts.begin(), config.contexts.end()))))
		return "context_set_conflict";
	coverage.proof.push_back(stream.open);
	coverage.proof.push_back(stream.close);
	std::string records;
	uint64_t count = 0;
	for (auto it = events.lower_bound({begin.source(), 0}); it != events.end() && it->first.first == begin.source();
	     ++it) {
		if (budget.interrupted())
			return "coverage_interrupted";
		const auto& e = *it->second;
		if (it->first.second < begin.first_seq() || it->first.second > end.last_seq())
			return "manifest_range_conflict";
		if (it->first.second != begin.first_seq() + count) {
			coverage.conflict = false;
			return count ? "missing_activity_segment" : "missing_activity_head";
		}
		if (!e.has_activity() || e.provider() != "etrace-cupti" || e.host_id() != stream.open->host_id() ||
		    !has_resource(e, begin.scope()))
			return "activity_scope_conflict";
		if (!config.sharing.empty() && (!owner || !e.has_execution_scope() ||
		                                e.execution_scope().host_boot_id() != owner->host_boot_id() ||
		                                key(e.execution_scope().process()) != key(owner->process()) ||
		                                !contexts.contains(key(e.execution_scope().context())) ||
		                                key(e.execution_scope().device()) != key(begin.scope())))
			return "activity_context_conflict";
		auto from = time_range(e.stamp()), to = time_range(e.activity().end());
		if (!from || !to || !elapsed(e.stamp(), e.activity().end()) || from->earliest > to->latest ||
		    from->earliest < a->earliest || to->latest > w->latest)
			return "activity_clock_conflict";
		const auto& kind = e.activity().activity_kind();
		if (kind == "cuda_nccl_kernel")
			coverage.opaque.emplace_back(from->earliest, to->latest);
		else if (kind == "cuda_kernel" || kind == "cuda_memcpy" || kind == "cuda_memset" ||
		         kind == "communication_progress") {
			coverage.work.emplace_back(from->earliest, to->latest);
			coverage.inner_work.emplace_back(from->latest, to->earliest);
			if (kind == "cuda_kernel") {
				coverage.compute.emplace_back(from->earliest, to->latest);
				coverage.inner_compute.emplace_back(from->latest, to->earliest);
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
}  // namespace

std::map<ResourceKey, DeviceCoverage> verify_device_coverage(const v1::WindowInput& input,
                                                             const std::map<EventKey, const v1::Event*>& events,
                                                             const SolveBudget& budget) {
	std::map<ResourceKey, DeviceCoverage> devices;
	for (const auto& cfg : budget.device_sources) {
		if (cfg.job == input.job_id()) {
			auto& d = devices[{cfg.physical_device.empty() ? "gpu" : "gpu_partition", cfg.host, cfg.device,
			                   cfg.generation}];
			if (!d.streams.empty()) {
				const auto& first = *d.streams.begin()->second.registration;
				if (cfg.sharing.empty() || cfg.sharing != first.sharing ||
				    cfg.physical_device != first.physical_device ||
				    cfg.physical_generation != first.physical_generation)
					d.conflict = true;
			}
			auto& stream = d.streams[cfg.source];
			if (stream.registration)
				d.conflict = true;
			stream.registration = &cfg;
		}
	}
	if (devices.empty())
		return devices;
	for (const auto& [id, event] : events) {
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
			if (marker)
				d.conflict = true;
			marker = event;
		} else if (event->has_activity() || event->has_lifecycle()) {
			for (const auto& r : event->resources()) {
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
	for (auto& [_, d] : devices) {
		if (d.conflict) {
			d.issue = "device_scope_conflict";
			continue;
		}
		for (auto& [source, stream] : d.streams) {
			d.issue = verify_stream(d, stream, events, budget);
			if (!d.issue.empty())
				break;
		}
		for (auto* intervals : {&d.work, &d.inner_work, &d.opaque, &d.compute, &d.inner_compute})
			merge_slices(*intervals);
	}
	return devices;
}
}  // namespace etrace::causality
