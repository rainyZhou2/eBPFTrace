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
	    (io.has_retry_after() && (io.phase() != IO::DEVICE_SERVICE || !valid(io.retry_after()) ||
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
		if (io.phase() != IO::COMMIT || g.candidates_size() > 64 ||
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
	if (io.phase() == IO::DEVICE_SERVICE)
		return io.accepted().empty() && io.has_end() && elapsed(start(event), io.end()).has_value();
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
	for (auto* field :
	     {&w.transfer_id(), &w.parallel_group(), &w.model_id(), &w.block_id(), &w.reuse_token(), &w.producer(),
	      &w.consumer(), &w.winner(), &w.parallel_mode(), &w.step_contract(), &w.rank_set_digest()})
		if (!field->empty() && !label(*field))
			return false;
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
