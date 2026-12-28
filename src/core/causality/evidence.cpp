#include "core/causality/evidence.h"

#include <algorithm>
#include <limits>
#include <set>

#include "core/causality/facts.h"

namespace etrace::causality {
namespace {
using IO = v1::StorageIO;
using Transfer = v1::TransferSegment;
bool token(std::string_view value) {
	return value.size() <= 256 && std::ranges::all_of(value, [](unsigned char ch) {
		       return ch >= 33 && ch < 127 && ch != '/' && ch != '\\';
	       });
}

bool label(const std::string& value) {
	return !value.empty() && value.size() <= 128;
}

}  // namespace
bool valid_progress_service(const v1::Event& e, std::string_view host) {
	return e.provider() == "etrace-pytorch" && e.contract_revision() == 1 && e.dependencies().empty() &&
	       !host.empty() && (e.host_id().empty() || e.host_id() == host) &&
	       e.execution().kind() == v1::RESOURCE_SERVICE && e.execution().predecessors_complete() &&
	       e.resources_size() == 2 && stable(e.resources(0)) && stable(e.resources(1)) &&
	       (e.resources(0).kind() == "gpu" || e.resources(0).kind() == "gpu_partition") &&
	       e.resources(0).scope() == host && e.resources(1).kind() == "communication_progress" &&
	       e.resources(1).scope() == host && elapsed(e.stamp(), e.execution().end()).value_or(0) > 0;
}
bool valid_topology(const v1::Event& event) {
	const auto& b = event.topology_binding();
	const auto& a = b.resource_a();
	const auto& r = b.resource_b();
	if (event.provider() != "etrace-storage" || event.contract_revision() != 1 || !event.dependencies().empty() ||
	    event.has_actor() || !event.resources().empty() || !stable(a) || !stable(r) || key(a) == key(r) ||
	    !b.generation() || b.valid_from_ns() < 0 || b.valid_until_ns() <= b.valid_from_ns() ||
	    b.observed_at_ns() <= 0 || event.stamp().normalized_ns() != b.observed_at_ns() ||
	    !time_range(event.stamp()) ||
	    (b.mapping_quality() != "authoritative" && b.mapping_quality() != "candidate") ||
	    b.missing_reasons_size() > 16 || b.complete() != b.missing_reasons().empty())
		return false;
	for (const auto* value : {&b.source(), &b.policy_hash(), &b.cluster(), &b.snapshot_id()})
		if (value->empty() || !token(*value))
			return false;
	for (const auto& reason : b.missing_reasons())
		if (reason.empty() || !token(reason))
			return false;
	if (b.relation() == "connected_to" || b.relation() == "powered_by") {
		const bool network = b.relation() == "connected_to";
		return a.scope() == event.host_id() &&
		       (network ? a.kind() == "nic" && r.kind() == "switch"
		                : a.kind() == "host_boot" && r.kind() == "power_feed") &&
		       token(b.path_set()) && !b.path_set().empty() && b.path_count() <= 64 && b.minimum_paths() &&
		       b.minimum_paths() <= b.path_count() && b.has_available();
	}
	if (!b.path_set().empty() || b.path_count() || b.minimum_paths() || b.has_available())
		return false;
	if (b.relation() == "runs_on")
		return a.kind() == "pod" && a.scope() == b.cluster() && r.kind() == "host_boot" &&
		       r.scope() == event.host_id();
	if (b.relation() == "part_of")
		return a.kind() == "container" && a.scope() == event.host_id() && r.kind() == "pod" &&
		       r.scope() == b.cluster();
	if (b.relation() == "located_in")
		return a.kind() == "host_boot" && a.scope() == event.host_id() && r.kind() == "rack" &&
		       r.scope() == b.cluster();
	if (b.relation() == "attached_to")
		return a.kind() == "nic" && a.scope() == event.host_id() && r.kind() == "host_boot" &&
		       r.scope() == event.host_id();
	if (b.relation() == "stored_on")
		return a.kind() == "storage_target" && a.scope() == event.host_id() && r.scope() == event.host_id() &&
		       (r.kind() == "nvme" || r.kind() == "ssd" || r.kind() == "block_device");
	return b.relation() == "served_by" && (a.kind() == "storage_object" || a.kind() == "storage_chain") &&
	       a.scope() == b.cluster() && r.kind() == "storage_target" && r.scope() == event.host_id();
}

bool valid_storage_io(const v1::Event& event) {
	const auto& io = event.storage_io();
	if (event.provider() != "etrace-storage" || event.contract_revision() != 1 || !event.dependencies().empty() ||
	    !IO::Phase_IsValid(io.phase()) || io.phase() == IO::UNSPECIFIED ||
	    !v1::Predicate_IsValid(io.acknowledgement()) || !v1::Outcome_IsValid(io.outcome()) ||
	    io.accepted_size() > 64 || io.required() > 64 ||
	    io.offset() > std::numeric_limits<uint64_t>::max() - io.length())
		return false;
	for (const auto* value : {&io.request_id(), &io.checkpoint_id(), &io.shard_id(), &io.future_id(), &io.cluster(),
	                          &io.placement_version(), &io.object_token(), &io.version_id(), &io.bucket_token(),
	                          &io.upload_id(), &io.snapshot_ref(), &io.fragment_id()})
		if (!token(*value))
			return false;
	if ((io.has_device() && (!valid(io.device()) || io.device().scope() != event.host_id())) ||
	    (io.has_target() && (!valid(io.target()) || io.target().scope() != event.host_id())) ||
	    ((io.require_topology() || !io.operation().empty()) && io.operation() != "READ" &&
	     io.operation() != "WRITE") ||
	    (io.backoff_ns() && !io.has_retry_after()) ||
	    (io.has_retry_after() &&
	     ((io.phase() != IO::DEVICE_SERVICE && io.phase() != IO::DEVICE_QUEUE) || !valid(io.retry_after()) ||
	      key(io.retry_after()) == key(event.id()) || io.attempt() < 2)))
		return false;
	if (io.has_join_begin() &&
	    (io.phase() != IO::CONSUME || !time_range(io.join_begin()) || !elapsed(io.join_begin(), event.stamp())))
		return false;
	if (io.has_controls()) {
		const auto& c = io.controls();
		if (io.phase() != IO::DEVICE_SERVICE || c.context_digest().size() != 64)
			return false;
		for (const auto* ref : {&c.before(), &c.peer(), &c.local(), &c.healthy_device()})
			if (ref->ByteSizeLong() && (!valid(*ref) || key(*ref) == key(event.id())))
				return false;
	}
	if (io.has_replay_gate()) {
		const auto& g = io.replay_gate();
		if ((io.phase() != IO::COMMIT && io.phase() != IO::EC_DECODE) || g.candidates_size() > 64 ||
		    (io.acknowledgement() != v1::ANY && io.acknowledgement() != v1::QUORUM))
			return false;
		std::set<EventKey> unique;
		for (const auto& id : g.candidates())
			if (!valid(id) || key(id) == key(event.id()) || !unique.insert(key(id)).second)
				return false;
	}
	std::set<EventKey> refs;
	for (const auto& id : io.accepted())
		if (!valid(id) || key(id) == key(event.id()) || !refs.insert(key(id)).second)
			return false;
	if (!token(io.io_id()) || io.extents_size() > 64 ||
	    (io.extents_size() && (io.io_id().empty() || io.phase() != IO::DEVICE_SERVICE)))
		return false;
	for (const auto& part : io.extents())
		if (part.request_id() != io.request_id() || part.attempt() != io.attempt() || !part.length() ||
		    part.offset() < io.offset() || part.offset() > io.offset() + io.length() ||
		    part.length() > io.offset() + io.length() - part.offset())
			return false;
	if (io.phase() == IO::DEVICE_QUEUE && (io.io_id().empty() || !refs.empty()))
		return false;
	if (io.phase() == IO::DEVICE_SERVICE &&
	    (refs.size() > 1 || (!refs.empty() && (io.io_id().empty() || io.has_retry_after()))))
		return false;
	if (io.phase() == IO::FLUSH_BARRIER && (!io.durable() || !io.buffered() || io.operation() != "WRITE"))
		return false;
	if (io.phase() == IO::EC_DECODE && (io.operation() != "READ" || io.acknowledgement() != v1::QUORUM))
		return false;
	if (io.phase() == IO::DEVICE_SERVICE || io.phase() == IO::DEVICE_QUEUE || io.phase() == IO::EC_DECODE ||
	    io.phase() == IO::FLUSH_BARRIER)
		return io.has_end() && elapsed(start(event), io.end()).has_value();
	return !io.has_end();
}

const v1::Identity* transfer_token(const v1::Event& e) {
	const auto& t = e.transfer_segment();
	for (auto& r : e.resources())
		if (r.kind() == "rdma_transfer" && stable(r) && r.scope() == e.job_id() &&
		    r.generation() == t.connection_epoch() && r.opaque_id() == t.transfer_id())
			return &r;
	return nullptr;
}

bool valid_transfer(const v1::Event& e) {
	const auto& t = e.transfer_segment();
	if (e.provider() != "etrace-transport" || e.contract_revision() != 1 || !e.dependencies().empty() ||
	    !stable(t.src()) || !stable(t.dst()) || t.src().kind() != "rdma_qp" || t.dst().kind() != "rdma_qp" ||
	    key(t.src()) == key(t.dst()) || !t.bytes() || !transfer_token(e) || t.direction().empty() ||
	    t.direction().size() > 64 || t.stage() == Transfer::UNSPECIFIED || !Transfer::Stage_IsValid(t.stage()) ||
	    t.proof().size() > 64 || t.operation().size() > 64 || t.transport().size() > 32 ||
	    !v1::Outcome_IsValid(t.outcome()))
		return false;
	if (t.stage() == Transfer::LOCAL_POST)
		return !t.has_previous() && t.src().scope() == e.host_id();
	return valid(t.previous()) && t.dst().scope() == e.host_id();
}

bool valid_workload(const v1::Event& e) {
	if (e.provider() != "etrace-workload" || e.contract_revision() != 1 || !e.dependencies().empty() || !end(e) ||
	    !elapsed(e.stamp(), *end(e)))
		return false;
	if (e.has_batch_membership()) {
		const auto& b = e.batch_membership();
		if ((b.has_boundary_ref() && !valid(b.boundary_ref())) || !label(b.run_key()) || !label(b.batch_id()) ||
		    !label(b.phase()) || !label(b.engine_version()) || !b.engine_epoch() || !b.batch_generation() ||
		    !v1::Outcome_IsValid(b.result()) || b.result() == v1::OUTCOME_UNSPECIFIED || b.members().empty() ||
		    b.members_size() > 256)
			return false;
		std::set<std::tuple<std::string_view, std::string_view, uint64_t>> unique;
		for (auto& m : b.members())
			if (!label(m.unit_key()) || m.branch().size() > 128 || !m.attempt() ||
			    !unique.emplace(m.unit_key(), m.branch(), m.attempt()).second)
				return false;
		return true;
	}
	const auto& w = e.workload_phase();
	for (auto* field : {&w.transfer_id(), &w.parallel_group(), &w.model_id(), &w.block_id(), &w.reuse_token(),
	                    &w.producer(), &w.consumer(), &w.winner(), &w.parallel_mode(), &w.step_contract(),
	                    &w.rank_set_digest(), &w.operation_id(), &w.checkpoint_id(), &w.resource_id()})
		if (!field->empty() && !label(*field))
			return false;
	if (w.expected_contributors() > 64 || w.required_operations_size() > 64 ||
	    w.accepted_tokens() > w.output_tokens() || (w.phase() == "TPOT" && w.output_tokens() == 1))
		return false;
	std::set<std::string_view> required;
	for (const auto& name : w.required_operations())
		if (!label(name) || name == w.operation_id() || !required.insert(name).second)
			return false;
	if (w.producer_epoch() &&
	    (w.workload_kind() == "training" || w.measurement_scope() != "server" || w.producer().empty() ||
	     w.consumer().empty() || w.producer() == w.consumer() || w.transfer_id().empty() || !w.kv_generation() ||
	     (w.phase() == "KV_TRANSFER_START"
	              ? w.producer() != e.host_id() || w.engine_epoch() != w.producer_epoch()
	              : w.consumer() != e.host_id() || (w.phase() != "KV_TRANSFER_END" && w.phase() != "KV_AVAILABLE" &&
	                                                !(w.phase() == "KV_CONSUME" && w.winner() == "TRANSFER")))))
		return false;
	if (w.workload_kind() == "training") {
		if ((!w.operation_id().empty() || !required.empty()) &&
		    (!w.has_global_step() || !w.world_size() || !w.has_rank() || w.parallel_group().empty() ||
		     w.parallel_mode().empty() || w.measurement_scope() != "training"))
			return false;
		if ((w.phase() == "TRAINING_SCHEDULE" || w.phase() == "MOE_DISPATCH") &&
		    (w.operation_id().empty() || !w.expected_contributors() || !required.empty() ||
		     (w.phase() == "TRAINING_SCHEDULE" ? w.microbatch() != 0 : w.parallel_mode() != "MOE")))
			return false;
		const bool expert = w.phase() == "MOE_ROUTE" || w.phase() == "MOE_EXPERT";
		if (expert != w.has_expert_id() || expert != bool(w.routed_tokens()) ||
		    (!w.checkpoint_id().empty() && !w.phase().starts_with("CHECKPOINT_")) ||
		    (!w.resource_id().empty() && w.phase() != "CHECKPOINT_CONTENTION" &&
		     w.phase() != "CHECKPOINT_WRITE") ||
		    (w.phase() == "CHECKPOINT_CONTENTION" && (w.checkpoint_id().empty() || w.resource_id().empty())) ||
		    (w.phase() == "CHECKPOINT_WRITE" && w.checkpoint_id().empty()))
			return false;
	} else if (w.has_expert_id() || w.routed_tokens() || !w.checkpoint_id().empty() || !w.resource_id().empty()) {
		return false;
	}
	if (w.accepted_tokens() > w.draft_tokens() || w.world_size() > 65536 ||
	    (w.world_size() && (!w.has_rank() || w.rank() >= w.world_size())))
		return false;
	if (!w.step_contract().empty() &&
	    (w.workload_kind() != "training" || (w.step_contract() != "LOCAL" && w.step_contract() != "ALL")))
		return false;
	if (w.step_contract() == "ALL" &&
	    (!w.has_global_step() || w.parallel_group().empty() || !w.world_size() || w.rank_set_digest().size() != 64))
		return false;
	if (!w.winner().empty() &&
	    (w.phase() != "KV_CONSUME" ||
	     (w.winner() != "TRANSFER" && w.winner() != "VERIFIED_HIT" && w.winner() != "RECOMPUTE")))
		return false;
	return (w.workload_kind() == "sglang" || w.workload_kind() == "vllm" || w.workload_kind() == "training") &&
	       label(w.run_key()) && label(w.unit_key()) && label(w.phase()) && w.attempt() && w.engine_epoch() &&
	       label(w.measurement_scope()) && label(w.engine_version()) && w.branch().size() <= 128 &&
	       w.reused_tokens() <= w.input_tokens() && w.batch_id().size() <= 128 &&
	       (w.batch_id().empty() == !w.batch_generation()) && w.model_version().size() <= 128 &&
	       w.cache_namespace().size() <= 128 && v1::Outcome_IsValid(w.result()) &&
	       w.result() != v1::OUTCOME_UNSPECIFIED &&
	       (w.phase() != "OUTPUT" || (w.output_tokens() && w.has_token_index())) &&
	       (!w.has_boundary_ref() || valid(w.boundary_ref()));
}

bool valid_membership_chunk(const v1::GroupMembership& c) {
	if (c.group_uuid().empty() || c.group_uuid().size() > 256 || !c.epoch() ||
	    (c.rank_space() != v1::RANK_GLOBAL && c.rank_space() != v1::RANK_LOCAL) ||
	    c.chunk_index() >= c.chunk_count() || c.chunk_count() > c.count() ||
	    c.count() > static_cast<uint64_t>(c.chunk_count()) * 256 || c.mappings().empty() ||
	    c.mappings_size() > 256 || c.digest().size() != 64)
		return false;
	for (const auto& binding : c.mappings()) {
		const auto& process = binding.process();
		const auto& device = binding.device();
		if (binding.local_rank() >= c.count() || !stable(process) || process.kind() != "process" ||
		    !stable(device) || (device.kind() != "gpu" && device.kind() != "gpu_partition") ||
		    process.scope() != device.scope() || binding.valid_from_ns() >= binding.valid_until_ns())
			return false;
	}
	return true;
}

}  // namespace etrace::causality
