#include "analysis/storage_io.h"

#include <algorithm>
#include <string_view>

namespace etrace::causality {
namespace {

using IO = v1::StorageIO;

bool multipart(const IO& io) {
	return (io.phase() == IO::COMMIT || io.phase() == IO::CONSUME) && !io.upload_id().empty() && !io.part_no();
}

bool versioned(const IO& io) {
	const bool object = !io.bucket_token().empty() || !io.object_token().empty() || !io.version_id().empty() ||
	                    !io.upload_id().empty() || io.part_no();
	return !object || (!io.bucket_token().empty() && !io.object_token().empty() && !io.version_id().empty() &&
	                   (multipart(io) || io.upload_id().empty() == (io.part_no() == 0)));
}

bool same_request(const IO& a, const IO& b, bool retry = false) {
	const bool accepted_part = b.phase() == IO::COMMIT && multipart(b) && a.phase() == IO::REPLICA_ACK &&
	                           a.part_no() && b.acknowledgement() == v1::ALL && !a.request_id().empty() &&
	                           a.attempt() && a.length();
	const bool same_attempt = a.request_id() == b.request_id() && (retry || a.attempt() == b.attempt()) &&
	                          a.part_no() == b.part_no() && a.offset() == b.offset() && a.length() == b.length();
	return (accepted_part || same_attempt) && a.checkpoint_id() == b.checkpoint_id() &&
	       a.commit_generation() == b.commit_generation() && a.future_id() == b.future_id() &&
	       a.shard_id() == b.shard_id() && a.cluster() == b.cluster() && a.operation() == b.operation() &&
	       a.require_topology() == b.require_topology() &&
	       (retry || (a.placement_version() == b.placement_version() && a.snapshot_ref() == b.snapshot_ref())) &&
	       a.object_token() == b.object_token() && a.bucket_token() == b.bucket_token() &&
	       a.version_id() == b.version_id() && a.upload_id() == b.upload_id();
}

bool hit(const ResourceView& view, const v1::Event& event) {
	const auto& io = event.storage_io();
	const auto* window = dynamic_cast<const Window*>(&view);
	if (window ? window->topology.check(event) != TopologyStatus::verified : io.require_topology())
		return false;
	const auto a = time_range(start(event));
	const auto b = time_range(dependency_time(event, true));
	return io.actual_hit() && !io.snapshot_ref().empty() && !io.placement_version().empty() && a && b &&
	       io.valid_from_ns() <= a->earliest && b->latest < io.valid_until_ns() && a->earliest <= b->latest &&
	       stable(io.device()) && stable(io.target()) && io.device().scope() == event.host_id() &&
	       io.target().scope() == event.host_id() &&
	       (io.device().kind() == "nvme" || io.device().kind() == "block_device" || io.device().kind() == "ssd") &&
	       io.target().kind() == "storage_target" && has_resource(event, io.device()) &&
	       has_resource(event, io.target()) && view.lifecycle_allows(event, io.device()) &&
	       view.lifecycle_allows(event, io.target());
}

const v1::Identity* binding_resource(const v1::Event& event) {
	const auto& io = event.storage_io();
	if (io.phase() == IO::REPLICA_ACK || io.phase() == IO::FLUSH_BARRIER || io.phase() == IO::DEVICE_SERVICE)
		return &io.target();
	const bool commit = io.phase() == IO::COMMIT || io.phase() == IO::EC_DECODE;
	for (const auto& resource : event.resources()) {
		if (resource.kind() == (commit ? "checkpoint_shard" : "checkpoint_future") && stable(resource) &&
		    resource.scope() == event.job_id() && resource.generation() == io.commit_generation() &&
		    resource.opaque_id() == (commit ? io.shard_id() : io.future_id()))
			return &resource;
	}
	return nullptr;
}

bool accepted_count(const IO& io) {
	if (io.phase() == IO::REPLICA_ACK || io.phase() == IO::FLUSH_BARRIER)
		return io.accepted_size() > 0;
	if (io.phase() != IO::COMMIT && io.phase() != IO::EC_DECODE)
		return io.accepted_size() == 1;
	if (!io.required() || static_cast<uint32_t>(io.accepted_size()) != io.required())
		return false;
	return io.acknowledgement() == v1::ALL || io.acknowledgement() == v1::QUORUM ||
	       (io.acknowledgement() == v1::ANY && io.required() == 1);
}

bool ordered(const v1::Event& prerequisite, const v1::Event& dependent) {
	const auto& finish = dependency_time(prerequisite, true);
	const auto& begin = start(dependent);
	if (comparable(prerequisite, finish, dependent, begin) && finish.raw_ns() > begin.raw_ns())
		return false;
	const auto a = time_range(finish);
	const auto b = time_range(begin);
	return a && b && a->earliest <= b->latest;
}

bool failed_attempt(const IO& io) {
	return io.outcome() == v1::ERROR || io.outcome() == v1::TIMED_OUT || io.outcome() == v1::CANCELLED;
}

bool same_writeback(const v1::Event& before, const v1::Event& after) {
	auto matches = [](const auto& a, const auto& b) {
		for (const auto& r : a.resources())
			if (r.kind() == "storage_writeback" && (!stable(r) || !has_resource(b, r)))
				return false;
		return true;
	};
	return matches(before, after) && matches(after, before);
}

bool valid_dispatch(const Window& window, const v1::Event& service) {
	const auto& io = service.storage_io();
	if (io.accepted().empty())
		return true;
	const auto* queue = window.find_event(key(io.accepted(0)));
	return queue && queue->has_storage_io() && window.contains_interval(*queue) &&
	       !window.gaps.contains(queue->id().source_instance()) &&
	       storage_binding(window, *queue, service, io.target());
}

bool retry_binding(const ResourceView& view, const v1::Event& before, const v1::Event& after,
                   const v1::Identity& resource) {
	const auto& a = before.storage_io();
	const auto& b = after.storage_io();
	if (a.phase() != IO::DEVICE_SERVICE || (b.phase() != IO::DEVICE_SERVICE && b.phase() != IO::DEVICE_QUEUE) ||
	    !b.has_retry_after() || key(before.id()) != key(b.retry_after()) || before.job_id() != after.job_id() ||
	    !failed_attempt(a) || !a.attempt() || b.attempt() - 1 != a.attempt() || !same_request(a, b, true) ||
	    !versioned(a) || resource.kind() != "storage_request" || resource.opaque_id() != b.request_id() ||
	    resource.scope() != after.job_id() || resource.generation() != b.commit_generation() ||
	    !has_resource(before, resource) || !has_resource(after, resource) ||
	    !view.lifecycle_allows(before, resource) || !view.lifecycle_allows(after, resource) || !hit(view, before) ||
	    !hit(view, after) || !ordered(before, after))
		return false;
	const auto finish = time_range(a.end());
	const auto begin = time_range(after.stamp());
	return finish && begin && finish->latest <= begin->earliest &&
	       distance(finish->latest, begin->earliest) >= b.backoff_ns();
}

v1::Relation relation(IO::Phase phase) {
	switch (phase) {
		case IO::FLUSH_BARRIER:
		case IO::DEVICE_SERVICE:
		case IO::REPLICA_ACK:
			return v1::RELATION_STORAGE_REQUEST;
		case IO::EC_DECODE:
		case IO::COMMIT:
			return v1::RELATION_COMPLETION_ACK;
		case IO::CONSUME:
			return v1::RELATION_WORKLOAD_CONSUME;
		default:
			return v1::RELATION_UNSPECIFIED;
	}
}

}  // namespace

bool equivalent_ack(const Window& window, const v1::Event& ack, const v1::Event& commit) {
	const auto& a = ack.storage_io();
	const auto& b = commit.storage_io();
	const auto* resource = binding_resource(commit);
	return resource && a.phase() == IO::REPLICA_ACK && (b.phase() == IO::EC_DECODE || b.phase() == IO::COMMIT) &&
	       a.outcome() == v1::SATISFIED && ack.job_id() == commit.job_id() && same_request(a, b) && !multipart(b) &&
	       versioned(b) && accepted_count(a) && hit(window, ack) && has_resource(ack, *resource) &&
	       window.lifecycle_allows(ack, *resource) && window.contains_interval(ack) &&
	       !window.gaps.contains(ack.id().source_instance());
}

bool storage_binding(const ResourceView& view, const v1::Event& prerequisite, const v1::Event& dependent,
                     const v1::Identity& resource) {
	const auto& a = prerequisite.storage_io();
	const auto& b = dependent.storage_io();
	if (b.has_retry_after())
		return retry_binding(view, prerequisite, dependent, resource);
	const bool failed_dispatch =
	        a.phase() == IO::DEVICE_QUEUE && b.phase() == IO::DEVICE_SERVICE && failed_attempt(b);
	const auto* expected = binding_resource(dependent);
	if (!expected || !stable(resource) || key(resource) != key(*expected) ||
	    prerequisite.job_id() != dependent.job_id() || a.outcome() != v1::SATISFIED ||
	    (b.outcome() != v1::SATISFIED && !failed_dispatch) || !accepted_count(b) || !same_request(a, b) ||
	    !versioned(b) || !ordered(prerequisite, dependent) || !has_resource(prerequisite, resource) ||
	    !has_resource(dependent, resource) || !view.lifecycle_allows(prerequisite, resource) ||
	    !view.lifecycle_allows(dependent, resource) ||
	    std::ranges::none_of(b.accepted(), [&](const auto& id) { return key(id) == key(prerequisite.id()); }))
		return false;
	if (b.phase() == IO::REPLICA_ACK || b.phase() == IO::FLUSH_BARRIER || b.phase() == IO::DEVICE_SERVICE) {
		const bool correct_stage =
		        b.phase() == IO::DEVICE_SERVICE
		                ? (a.phase() == IO::DEVICE_QUEUE && a.io_id() == b.io_id() &&
		                   a.end().normalized_ns() == dependent.stamp().normalized_ns())
		                : (b.phase() == IO::REPLICA_ACK && b.buffered()
		                           ? a.phase() == IO::FLUSH_BARRIER && a.durable() && b.accepted_size() == 1
		                           : a.phase() == IO::DEVICE_SERVICE && a.buffered() == b.buffered());
		return correct_stage && same_writeback(prerequisite, dependent) && hit(view, prerequisite) &&
		       hit(view, dependent) && key(a.device()) == key(b.device()) &&
		       key(a.target()) == key(b.target()) && a.fragment_id() == b.fragment_id();
	}
	if (b.phase() == IO::COMMIT && a.phase() == IO::EC_DECODE)
		return b.acknowledgement() == v1::ALL && b.required() == 1 &&
		       prerequisite.host_id() == dependent.host_id();
	if (b.phase() == IO::COMMIT || b.phase() == IO::EC_DECODE)
		return a.phase() == IO::REPLICA_ACK && hit(view, prerequisite);
	return a.phase() == IO::COMMIT && b.phase() == IO::CONSUME && b.joined();
}

std::vector<v1::Dependency> storage_dependencies(const Window& window, const v1::Event& event,
                                                 std::set<std::string>& reasons) {
	const auto& io = event.storage_io();
	auto reject = [&](const char* reason) {
		reasons.insert(reason);
		if (io.has_retry_after() || !io.accepted().empty() ||
		    (io.phase() != IO::DEVICE_QUEUE && io.phase() != IO::DEVICE_SERVICE))
			reasons.insert("missing_prerequisite");
		return std::vector<v1::Dependency>{};
	};
	if (window.incomplete_index || window.gaps.contains(event.id().source_instance()) ||
	    !window.contains_interval(event))
		return reject("incomplete_storage_window");
	if (io.phase() == IO::CONSUME && !io.joined())
		return reject("checkpoint_not_joined");
	if (io.outcome() != v1::SATISFIED && io.phase() != IO::DEVICE_SERVICE)
		return reject("failed_storage_attempt");
	const auto topology = window.topology.check(event);
	if (topology != TopologyStatus::verified)
		return reject(topology == TopologyStatus::ambiguous ? "ambiguous_topology" : "incomplete_topology");
	if (!versioned(io))
		return reject("unversioned_storage_object");
	if (io.request_id().empty() || !io.attempt() || !io.commit_generation() || io.checkpoint_id().empty() ||
	    io.future_id().empty() || io.shard_id().empty() || io.cluster().empty() || !io.length() ||
	    io.snapshot_ref().empty() || io.placement_version().empty())
		return reject("incomplete_storage_mapping");
	if (io.phase() == IO::DEVICE_QUEUE || (io.phase() == IO::DEVICE_SERVICE && io.accepted().empty())) {
		if (!hit(window, event))
			return reject("unverified_storage_hit");
		if (io.outcome() != v1::SATISFIED)
			reasons.insert("failed_storage_attempt");
		if (!io.has_retry_after())
			return {};
		if (!window.scan_candidates())
			return {};
		const auto* failed = window.find_event(key(io.retry_after()));
		if (!failed || !window.contains_interval(*failed) ||
		    window.gaps.contains(io.retry_after().source_instance()))
			return reject("missing_storage_retry");
		if (!failed->has_storage_io() || failed->storage_io().phase() != IO::DEVICE_SERVICE ||
		    !valid_dispatch(window, *failed))
			return reject("unverified_storage_dispatch");
		for (const auto& resource : event.resources()) {
			if (!retry_binding(window, *failed, event, resource))
				continue;
			v1::Dependency retry;
			*retry.mutable_prerequisite() = failed->id();
			*retry.mutable_resource() = resource;
			retry.set_relation(v1::RELATION_STORAGE_REQUEST);
			return {retry};
		}
		return reject("unverified_storage_retry");
	}
	if (!accepted_count(io))
		return reject("incomplete_storage_acknowledgement");
	const auto* resource = binding_resource(event);
	if (!resource)
		return reject("missing_storage_resource");
	std::vector<v1::Dependency> dependencies;
	std::map<uint32_t, const IO*> parts;
	std::map<uint64_t, uint64_t> ranges;
	std::set<std::string_view> physical;
	std::set<ResourceKey> targets;
	std::set<std::string_view> fragments;
	for (const auto& id : io.accepted()) {
		if (!window.scan_candidates())
			return {};
		const auto* parent = window.find_event(key(id));
		if (!parent || !parent->has_storage_io() || window.gaps.contains(id.source_instance()) ||
		    !window.contains_interval(*parent))
			return reject("missing_storage_evidence");
		if (!storage_binding(window, *parent, event, *resource))
			return reject("storage_binding_conflict");
		if ((parent->storage_io().phase() == IO::FLUSH_BARRIER ||
		     parent->storage_io().phase() == IO::EC_DECODE) &&
		    storage_dependencies(window, *parent, reasons).empty())
			return reject("unverified_storage_hit");
		if (parent->storage_io().phase() == IO::DEVICE_SERVICE) {
			if (!valid_dispatch(window, *parent))
				return reject("unverified_storage_dispatch");
			auto& service = parent->storage_io();
			if (service.extents().empty() && io.accepted_size() != 1)
				return reject("missing_physical_extent");
			if (!service.extents().empty() && !physical.insert(service.io_id()).second)
				return reject("duplicate_physical_extent");
			for (const auto& part : service.extents())
				if (!ranges.emplace(part.offset(), part.length()).second)
					return reject("overlapping_physical_extent");
		}
		if ((io.phase() == IO::COMMIT || io.phase() == IO::EC_DECODE) &&
		    parent->storage_io().phase() == IO::REPLICA_ACK) {
			const auto& ack = parent->storage_io();
			if (multipart(io)) {
				if (!ack.part_no() || !parts.emplace(ack.part_no(), &ack).second)
					return reject("ambiguous_upload_part");
			} else if (!targets.insert(key(ack.target())).second ||
			           (io.acknowledgement() == v1::QUORUM &&
			            (ack.fragment_id().empty() || !fragments.insert(ack.fragment_id()).second)))
				return reject("non_independent_storage_fragments");
			if (!accepted_count(ack))
				return reject("unverified_storage_hit");
			if (storage_dependencies(window, *parent, reasons).empty())
				return reject("unverified_storage_hit");
		}
		auto& dependency = dependencies.emplace_back();
		dependency.set_relation(relation(io.phase()));
		*dependency.mutable_prerequisite() = id;
		*dependency.mutable_resource() = *resource;
	}
	if (!ranges.empty()) {
		auto cursor = io.offset();
		for (auto [offset, length] : ranges) {
			if (cursor != offset)
				return reject("incomplete_physical_extent");
			cursor += length;
		}
		if (cursor != io.offset() + io.length())
			return reject("incomplete_physical_extent");
	}
	if (!parts.empty()) {
		auto next = io.offset();
		for (const auto& [_, part] : parts) {
			if (part->offset() != next)
				return reject("incomplete_upload_range");
			next = part->offset() + part->length();
		}
		if (next != io.offset() + io.length())
			return reject("incomplete_upload_range");
	}
	return dependencies;
}

}  // namespace etrace::causality
