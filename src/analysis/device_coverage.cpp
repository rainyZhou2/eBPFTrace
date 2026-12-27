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

std::string_view verify_stream(DeviceCoverage& coverage, const Events& events, const SolveBudget& budget) {
	if (!coverage.open)
		return "missing_start_manifest";
	if (!coverage.close)
		return "missing_end_manifest";
	auto& begin = coverage.open->coverage_manifest();
	auto& end = coverage.close->coverage_manifest();
	if (begin.sampled() || end.sampled())
		return "sampled_activity";
	if (begin.dropped() || end.dropped())
		return "provider_loss";
	if (!begin.exclusive() || !end.exclusive())
		return "unobserved_contexts";
	for (auto* m : {&begin, &end}) {
		if (std::set<std::string>(m->classes().begin(), m->classes().end()) !=
		    std::set<std::string>{"compute", "copy", "communication"})
			return "incomplete_activity_classes";
	}
	if (!begin.has_first_seq() || !begin.first_seq() || !end.has_event_count() || !end.has_last_seq() ||
	    !end.has_first_seq() || !end.has_watermark() || end.digest().empty())
		return "missing_manifest_fields";
	const auto a = time_range(coverage.open->stamp());
	const auto b = time_range(coverage.close->stamp());
	const auto w = time_range(end.watermark());
	if (!a || !b || !w)
		return "clock_unbounded";
	coverage.conflict = true;
	if (coverage.open->id().sequence() >= coverage.close->id().sequence() || a->earliest > w->latest ||
	    w->earliest > b->latest)
		return "clock_order_conflict";
	if (begin.first_seq() != end.first_seq() || end.last_seq() < begin.first_seq() - 1 ||
	    end.last_seq() - (begin.first_seq() - 1) != end.event_count())
		return "manifest_count_conflict";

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
		if (!e.has_activity() || e.provider() != "etrace-cupti" || e.host_id() != coverage.open->host_id() ||
		    !has_resource(e, begin.scope()))
			return "activity_scope_conflict";
		auto from = time_range(e.stamp()), to = time_range(e.activity().end());
		if (!from || !to || !elapsed(e.stamp(), e.activity().end()) || from->earliest > to->latest ||
		    from->earliest < a->earliest || to->latest > w->latest)
			return "activity_clock_conflict";
		const auto& kind = e.activity().activity_kind();
		if (kind == "cuda_nccl_kernel")
			coverage.opaque.emplace_back(from->earliest, to->latest);
		else if (kind == "cuda_kernel" || kind == "cuda_memcpy" || kind == "cuda_memset" ||
		         kind == "communication_progress")
			coverage.work.emplace_back(from->earliest, to->latest);
		else {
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
	merge_slices(coverage.work);
	merge_slices(coverage.opaque);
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
			if (d.registration)
				d.conflict = true;
			d.registration = &cfg;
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
			if (d.registration->attestor != id.first || manifest.source() != d.registration->source ||
			    manifest.epoch() != d.registration->epoch) {
				d.conflict = true;
				continue;
			}
			auto& marker = manifest.close_kind() == v1::CoverageManifest::OPEN ? d.open : d.close;
			if (marker)
				d.conflict = true;
			marker = event;
		} else if (event->has_activity() || event->has_lifecycle()) {
			for (const auto& resource : event->resources()) {
				auto match = devices.find(key(resource));
				if (match != devices.end() && (event->has_lifecycle() || resource.partial() ||
				                               match->second.registration->source != id.first))
					match->second.conflict = true;
			}
			if (event->has_lifecycle()) {
				auto match = devices.find(key(event->lifecycle().resource()));
				if (match != devices.end())
					match->second.conflict = true;
			}
		}
	}
	for (auto& [_, d] : devices)
		d.issue = d.conflict ? "device_scope_conflict" : verify_stream(d, events, budget);
	return devices;
}
}  // namespace etrace::causality
