#include "analysis/nccl_evidence.h"

#include <algorithm>
#include <array>

#include "causality/window.h"
#include "platform/hex.h"

namespace etrace::causality {
namespace {

bool proxy(const v1::Event& event) {
	const auto& c = event.collective();
	const auto& op = c.operation().name();
	return event.contract_revision() == 1 && event.provider() == "etrace-nccl" &&
	       c.phase_origin() == "nccl_proxy_callback" && c.rank_space() == v1::RANK_LOCAL &&
	       (op == "AllReduce" || op == "AllGather" || op == "ReduceScatter") &&
	       c.sequence_namespace() == "nccl_v5:" + op && stable(c.device()) &&
	       key(event.execution_scope().device()) == key(c.device());
}

const v1::Identity* external(const v1::Event& event) {
	const v1::Identity* token = nullptr;
	for (const auto& resource : event.resources()) {
		if (resource.kind() != "cuda_external")
			continue;
		if (token || !stable(resource) || resource.scope() != event.host_id())
			return nullptr;
		token = &resource;
	}
	return token;
}

bool channel_proof(const v1::Event& done, std::string_view capture) {
	const v1::Identity* channels = nullptr;
	for (const auto& resource : done.resources()) {
		if (resource.kind() != "nccl_kernel_channels")
			continue;
		if (channels || !stable(resource) || resource.scope() != done.host_id() ||
		    resource.generation() != done.collective().membership_epoch())
			return false;
		channels = &resource;
	}

	// Pre-channel captures remain replayable. A marked completion cannot fall back to the old proof.
	constexpr std::string_view legacy = "nccl-wait-v1:";
	if (!channels)
		return capture.starts_with(legacy) && is_lower_hex(capture.substr(legacy.size()), 64);

	constexpr std::string_view prefix = "nccl-wait-v2:";
	constexpr std::string_view version = "v1:";
	const std::string_view marker = channels->opaque_id();
	if (!capture.starts_with(prefix) || !marker.starts_with(version))
		return false;
	const auto mask = marker.substr(version.size());
	capture.remove_prefix(prefix.size());
	if (!is_lower_hex(mask, 16) || mask == "0000000000000000" || !capture.starts_with(mask))
		return false;
	capture.remove_prefix(mask.size());
	return capture.starts_with(':') && is_lower_hex(capture.substr(1), 64);
}

bool covered(const CoverageStream& stream, TimeRange begin, TimeRange end) {
	const auto& cfg = *stream.registration;
	if (cfg.owner_begin_ns && (begin.earliest < static_cast<int64_t>(cfg.owner_begin_ns) ||
	                           end.latest > static_cast<int64_t>(cfg.owner_end_ns)))
		return false;
	if (!stream.segmented)
		return begin.earliest >= time_range(stream.open->stamp())->latest &&
		       end.latest <= time_range(stream.close->coverage_manifest().watermark())->earliest;
	return std::ranges::any_of(stream.sealed, [&](const auto& frame) {
		return begin.earliest >= frame.second.first && end.latest <= frame.second.second;
	});
}

}  // namespace

std::optional<NcclBinding> bind_nccl(const Window& window, const v1::Event& ready, const DeviceCoverage& coverage) {
	const auto* token = external(ready);
	if (!token || !proxy(ready) || window.incomplete_index || window.incomplete_candidates || coverage.conflict ||
	    !coverage.issue.empty() || coverage.classes.size() != 3)
		return {};
	const auto records = window.events_for_resource(key(*token));
	if (records.size() != 2 || !window.scan_candidates(2))
		return {};
	const auto* kernel = records[0] == &ready ? records[1] : records[0];
	const auto* linked = external(*kernel);
	if (!linked || key(*linked) != key(*token) || !coverage.nccl_kernels.contains(key(kernel->id())) ||
	    !same_process(ready.execution_scope(), kernel->execution_scope()) ||
	    key(kernel->execution_scope().device()) != key(ready.collective().device()) ||
	    window.gaps.contains(kernel->id().source_instance()))
		return {};
	const auto stream = coverage.streams.find(kernel->id().source_instance());
	const auto bracket = time_range(ready.stamp());
	const auto begin = *time_range(kernel->stamp());
	const auto end = *time_range(kernel->activity().end());
	auto gap = [&](const TimeSlices& spans) {
		auto it = std::ranges::upper_bound(spans, begin.earliest, {}, &TimeSlice::second);
		return it != spans.end() && it->first < end.latest;
	};
	if (stream == coverage.streams.end() || !stream->second.verified || !bracket ||
	    begin.earliest < bracket->earliest || begin.latest > bracket->latest || begin.latest >= end.earliest ||
	    !covered(stream->second, begin, end) || gap(coverage.unknown) || gap(coverage.expired))
		return {};
	return NcclBinding{&ready, kernel, &coverage};
}

bool matches_nccl_wait(const v1::Event& observation, const v1::Event& done, const NcclBinding& local,
                       const NcclBinding& peer, TimeRange begin, TimeRange end) {
	const auto& stall = observation.device_stall();
	const auto& stream = local.coverage->streams.at(local.kernel->id().source_instance());
	if (!proxy(done) || !same_process(done.execution_scope(), local.ready->execution_scope()) ||
	    done.id().source_instance() != local.ready->id().source_instance() ||
	    observation.provider() != "etrace-device-coverage" || observation.contract_revision() != 1 ||
	    observation.id().source_instance() != stream.registration->attestor ||
	    !channel_proof(done, observation.capture_ref()))
		return false;
	const std::array refs{peer.ready, &done, local.ready, local.kernel, peer.kernel};
	if (!std::ranges::equal(stall.blocker_refs(), refs,
	                        [](const auto& id, auto* event) { return key(id) == key(event->id()); }))
		return false;
	const auto finish = *time_range(done.stamp());
	const auto stop = *time_range(local.kernel->activity().end());
	return begin.latest < end.earliest && begin.earliest >= time_range(local.kernel->stamp())->latest &&
	       end.latest <= time_range(peer.kernel->stamp())->earliest && end.latest <= stop.earliest &&
	       stop.earliest >= finish.earliest && stop.latest <= finish.latest;
}

}  // namespace etrace::causality
