#include "graph_worker/publication.h"
#include "causality/manifest.h"
#include "causality/partition/window_graph.h"
#include "causality/v2/partition.pb.h"
#include "platform/digest.h"
#include "platform/hex.h"

namespace etrace::causality {
RevisionStore::RevisionStore(Repository& repository, std::string_view tenant, const Job& job)
    : repo_(repository), tenant_(tenant), job_(job) {}

std::string RevisionStore::read(ArtifactKind kind, const std::string& digest) const {
	if (!is_lower_hex(digest, 64))
		throw InvalidSnapshot();
	auto rows = repo_.artifacts(tenant_, digest, job_.revision, job_.input_cutoff, kind, 2);
	if (rows.empty())
		throw PublicationError("committed_output_unavailable", true);
	if (rows.size() != 1 || rows.front().digest != digest || sha256_hex(rows.front().data) != digest)
		throw InvalidSnapshot();
	return std::move(rows.front().data);
}

std::string RevisionStore::stage(ArtifactKind kind, std::string data) const {
	auto digest = sha256_hex(data);
	repo_.save_artifact(tenant_, digest, job_.revision, job_.input_cutoff, kind, {digest, std::move(data)});
	read(kind, digest);
	return digest;
}

void ShardReceipt::write_frontier(v2::RevisionManifest& root) const {
	if (folded) {
		root.set_reused_ports(frontier.reused);
		for (const auto& [identity, time] : frontier.finishes) {
			auto& port = *root.add_ports();
			port.set_identity(identity);
			port.set_finish_ns(time);
		}
	}
}

std::string RevisionStore::seal(const v1::Diagnosis& diagnosis, const ShardReceipt& receipt) const {
	v2::RevisionManifest root;
	root.set_diagnosis_id(job_.id);
	root.set_revision(job_.revision);
	root.set_cutoff(job_.input_cutoff);
	root.set_request_digest(sha256_hex(job_.request.SerializeAsString()));
	root.set_snapshot_digest(diagnosis.snapshot_ref());
	root.set_diagnosis(diagnosis.SerializeAsString());
	root.set_plan_digest(receipt.plan);
	for (const auto& result : receipt.results)
		root.add_shard_results(result);
	receipt.write_frontier(root);
	return stage(ArtifactKind::publication, root.SerializeAsString());
}

v1::Diagnosis RevisionStore::recover(const Publication& committed, const v1::WindowInput& input,
                                     const std::string& fingerprint) const {
	v2::RevisionManifest root;
	v1::Diagnosis report;
	if (!root.ParseFromString(read(ArtifactKind::publication, committed.root)) || root.diagnosis_id() != job_.id ||
	    root.revision() != job_.revision || root.cutoff() != job_.input_cutoff ||
	    root.snapshot_digest() != fingerprint ||
	    root.request_digest() != sha256_hex(job_.request.SerializeAsString()) || !verify_manifest(input) ||
	    sha256_hex(fingerprint + root.diagnosis()) != committed.digest ||
	    !report.ParseFromString(root.diagnosis()) || report.tenant() != tenant_ ||
	    report.job_id() != job_.request.job_id() || report.snapshot_ref() != fingerprint ||
	    report.graph_revision() != job_.revision ||
	    report.manifest().SerializeAsString() != input.manifest().SerializeAsString())
		throw InvalidSnapshot();
	if (root.plan_digest().empty() != root.shard_results().empty())
		throw InvalidSnapshot();
	if (!root.plan_digest().empty()) {
		v2::PlanManifest plan;
		if (!plan.ParseFromString(read(ArtifactKind::plan, root.plan_digest())) || plan.tenant() != tenant_ ||
		    plan.diagnosis_id() != job_.id || plan.revision() != root.revision() ||
		    plan.cutoff() != root.cutoff() || plan.request_digest() != root.request_digest() ||
		    plan.shard_inputs_size() != root.shard_results_size())
			throw InvalidSnapshot();
		if (plan.algorithm() == partition::window_algorithm) {
			if (plan.shard_inputs_size() > static_cast<int>(partition::max_shards) ||
			    plan.shard_inputs_size() < 2 ||
			    input.stage_read().slices_size() != plan.shard_inputs_size())
				throw InvalidSnapshot();
			for (int i = 0; i < plan.shard_inputs_size(); ++i) {
				v2::LeafGraph leaf;
				const auto& slice = input.stage_read().slices(i);
				if (!leaf.ParseFromString(read(ArtifactKind::shard_result, root.shard_results(i))) ||
				    !partition::covers(leaf, plan, i) || slice.digest() != plan.shard_inputs(i) ||
				    slice.events() != plan.row_counts(i) || slice.bytes() != plan.byte_counts(i))
					throw InvalidSnapshot();
				if (!leaf.runs().empty())
					read(ArtifactKind::shard_input, leaf.evidence_digest());
			}
			return report;
		}
		if (plan.snapshot_digest() != fingerprint || plan.shard_inputs_size() > 16)
			throw InvalidSnapshot();
		for (int i = 0; i < plan.shard_inputs_size(); ++i) {
			v2::ShardResult result;
			if (!result.ParseFromString(read(ArtifactKind::shard_result, root.shard_results(i))) ||
			    result.input_digest() != plan.shard_inputs(i) ||
			    result.plan_digest() != root.plan_digest() || result.shard() != static_cast<unsigned>(i))
				throw InvalidSnapshot();
		}
	}
	return report;
}
}  // namespace etrace::causality
