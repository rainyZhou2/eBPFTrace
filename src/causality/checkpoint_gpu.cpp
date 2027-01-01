#include "causality/rules.h"

#include <charconv>
#include <string>
#include <string_view>

#include "analysis/storage_io.h"
#include "platform/digest.h"
#include "platform/hex.h"

namespace etrace::causality {
namespace {

bool identifier(std::string_view value) {
	constexpr std::string_view alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789._:+-";
	return !value.empty() && value.size() <= 128 && value.find_first_not_of(alphabet) == value.npos;
}

bool matches_capture(const Window& window, const v1::Event& event, const v1::Event& wait) {
	return event.provider() == "etrace-storage" && event.job_id() == wait.job_id() &&
	       event.capture_ref() == wait.capture_ref() && !window.gaps.contains(event.id().source_instance()) &&
	       window.contains_interval(event);
}

bool same_boundary(const v1::Event& wait, const v1::ClockStamp& a, const v1::Event& consume, const v1::ClockStamp& b) {
	return comparable(wait, a, consume, b) && a.domain() == "unix" && a.raw_ns() == b.raw_ns() &&
	       a.normalized_ns() == b.normalized_ns() && a.uncertainty_ns() == b.uncertainty_ns() && time_range(a) &&
	       time_range(b);
}

bool joined_checkpoint(const Window& window, const v1::Event& wait) {
	const auto& phase = wait.workload_phase();
	if (wait.provider() != "etrace-workload" || wait.capture_ref().empty() || phase.workload_kind() != "training" ||
	    phase.phase() != "CHECKPOINT_WAIT" || phase.engine_version() != "storage-v1" ||
	    phase.run_key() != wait.job_id() || phase.result() != v1::SATISFIED || !phase.has_rank() ||
	    !phase.has_global_step() || !phase.has_boundary_ref() || !phase.has_end() ||
	    !elapsed(wait.stamp(), phase.end()).value_or(0))
		return false;
	const auto* consume = window.find_event(key(phase.boundary_ref()));
	if (!consume || !matches_capture(window, *consume, wait))
		return false;
	const auto& io = consume->storage_io();
	if (io.phase() != v1::StorageIO::CONSUME || !io.joined() || io.outcome() != v1::SATISFIED ||
	    !io.has_join_begin() || io.accepted_size() != 1 || io.commit_generation() != phase.engine_epoch() ||
	    !same_boundary(wait, wait.stamp(), *consume, io.join_begin()) ||
	    !same_boundary(wait, phase.end(), *consume, consume->stamp()) || !identifier(io.checkpoint_id()) ||
	    !identifier(io.shard_id()))
		return false;
	// storage-v1 hashes the canonical JSON tuple. Identifiers cannot contain JSON escapes.
	const auto unit = sha256_hex("[\"" + io.checkpoint_id() + "\",\"" + io.shard_id() + "\"," +
	                             std::to_string(io.commit_generation()) + "]");
	const auto* commit = window.find_event(key(io.accepted(0)));
	if (phase.unit_key() != unit || !commit || !matches_capture(window, *commit, wait))
		return false;
	const v1::Identity* future = nullptr;
	for (const auto& resource : consume->resources()) {
		if (resource.kind() == "checkpoint_future") {
			if (future)
				return false;
			future = &resource;
		}
	}
	return future && storage_binding(window, *commit, *consume, *future);
}

bool matches_marker(const v1::Event& wait, std::string_view name, std::string_view value, uint64_t generation) {
	const auto* marker = local_resource(wait, name);
	return marker && stable(*marker) && marker->opaque_id() == value && marker->generation() == generation;
}

bool valid_uuid(std::string_view id) {
	return is_lower_hex(id, 32) && id.find_first_not_of('0') != id.npos;
}

bool valid_stream(const v1::ExecutionScope& scope) {
	const std::string_view context = scope.context().opaque_id();
	const std::string_view stream = scope.stream().opaque_id();
	if (scope.context().generation() != 1 || !valid_uuid(context.substr(0, context.find(':'))) ||
	    context.size() <= 33 || !stream.starts_with(context) || stream.size() <= context.size() + 1 ||
	    stream[context.size()] != ':')
		return false;
	const auto numeric = [](std::string_view text, uint32_t min, uint32_t max) {
		uint32_t value = 0;
		const auto end = text.data() + text.size();
		const auto parsed = std::from_chars(text.data(), end, value);
		return parsed.ec == std::errc{} && parsed.ptr == end && min <= value && value <= max &&
		       (text.size() == 1 || text.front() != '0');
	};
	return numeric(context.substr(33), 1, UINT32_MAX) &&
	       numeric(stream.substr(context.size() + 1), 0, UINT32_MAX - 1);
}

bool matches_launch(const Window& window, const v1::Event& wait, const v1::Event& kernel) {
	const auto& a = kernel.activity();
	const auto& scope = kernel.execution_scope();
	if (kernel.provider() != "etrace-cupti" || a.activity_kind() != "cuda_kernel" || a.has_launch_instance() ||
	    !a.stream_sequence() || !a.predecessors_complete() || !elapsed(kernel.stamp(), a.end()).value_or(0) ||
	    !stable(scope.process()) || scope.device().kind() != "gpu" || !valid_uuid(scope.device().opaque_id()) ||
	    key(scope.device()) != key(scope.physical_device()) || key(scope.stream()) != key(kernel.actor()) ||
	    !valid_stream(scope))
		return false;
	for (const auto* resource : {&scope.device(), &scope.context(), &scope.stream()}) {
		const auto* local = local_resource(kernel, resource->kind());
		if (!local || !stable(*local) || key(*local) != key(*resource) ||
		    !window.lifecycle_allows(kernel, *resource))
			return false;
	}
	const auto process = scope.host_boot_id() + ":" + std::to_string(scope.namespace_tgid()) + ":" +
	                     std::to_string(scope.pid_namespace());
	return matches_marker(wait, "checkpoint_process", process, scope.process().generation()) &&
	       matches_marker(wait, "checkpoint_gpu", scope.device().opaque_id(),
	                      wait.workload_phase().engine_epoch()) &&
	       matches_marker(wait, "checkpoint_stream", scope.stream().opaque_id(), scope.stream().generation());
}

}  // namespace

bool checkpoint_gpu_binding(const ResourceView& view, const v1::Event& wait, const v1::Event& kernel,
                            const v1::Identity& token) {
	const auto* window = dynamic_cast<const Window*>(&view);
	if (!window || window->incomplete_index || window->incomplete_candidates || wait.job_id() != kernel.job_id() ||
	    wait.host_id() != kernel.host_id() || !window->contains_interval(wait) ||
	    !window->contains_interval(kernel) || window->events_for_resource(key(token)).size() != 2 ||
	    !window->scan_candidates(4))
		return false;
	const auto& value = token.opaque_id();
	uint64_t id = 0;
	const auto parsed = std::from_chars(value.data(), value.data() + value.size(), id);
	if (!id || value.front() == '0' || parsed.ec != std::errc{} || parsed.ptr != value.data() + value.size() ||
	    token.generation() != 1 || !matches_marker(wait, "cuda_external", value, 1) ||
	    !matches_marker(kernel, "cuda_external", value, 1))
		return false;
	const auto ready = time_range(wait.workload_phase().end());
	const auto launch = time_range(kernel.stamp());
	return ready && launch && ready->latest <= launch->earliest && matches_launch(*window, wait, kernel) &&
	       joined_checkpoint(*window, wait);
}

}  // namespace etrace::causality
