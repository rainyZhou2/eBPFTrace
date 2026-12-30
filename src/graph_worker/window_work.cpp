#include <algorithm>
#include <format>
#include "causality/partition/window_graph.h"
#include "causality/solver_policy.h"
#include "graph_worker/heartbeat.h"
#include "graph_worker/shard_work.h"
#include "platform/backoff.h"
#include "platform/digest.h"
#include "platform/hex.h"
#include "platform/sync.h"
#include "storage/window_partitions.h"

namespace etrace::causality {
namespace {
constexpr size_t total_limit = 6ULL << 30;
std::string policy_digest(const SolveBudget& budget, const Job& job) {
	v1::WindowInput input;
	input.set_job_id(job.request.job_id());
	pin_solver_policy(input, budget);
	return sha256_hex(input.solver_policy().SerializeAsString());
}
std::string inventory_digest(const v2::PlanManifest& plan) {
	std::string data = plan.policy_digest() + plan.route_digest() + plan.cluster_uid() + "/" +
	                   std::to_string(plan.routing_epoch()) + "/" + std::to_string(plan.segment_size()) + "/";
	for (auto& digest : plan.shard_inputs())
		data += digest;
	return sha256_hex(data);
}
bool matches(const Inventory& inventory, const v2::PlanManifest& plan) {
	if (inventory.route != plan.route_digest() ||
	    inventory.partitions.size() != static_cast<size_t>(plan.shard_inputs_size()))
		return false;
	for (int i = 0; i < plan.shard_inputs_size(); ++i)
		if (inventory.partitions[i] !=
		    FactPartition{plan.row_counts(i), plan.byte_counts(i), plan.shard_inputs(i)})
			return false;
	return true;
}
void reuse(const v2::RevisionManifest& root, const v2::PlanManifest& prior, v2::PlanManifest& plan) {
	if (prior.tenant() != plan.tenant() || prior.diagnosis_id() != plan.diagnosis_id() ||
	    prior.revision() != root.revision() || prior.cutoff() != root.cutoff() ||
	    prior.algorithm() != plan.algorithm() || prior.request_digest() != plan.request_digest() ||
	    prior.policy_digest() != plan.policy_digest() || prior.route_digest() != plan.route_digest() ||
	    prior.segment_size() != plan.segment_size() || prior.routing_epoch() != plan.routing_epoch() ||
	    prior.cluster_uid() != plan.cluster_uid() || prior.shard_inputs_size() != plan.shard_inputs_size() ||
	    root.shard_results_size() != plan.shard_inputs_size() ||
	    prior.row_counts_size() != plan.shard_inputs_size())
		return;
	size_t changed = 0, total = 0;
	for (int i = 0; i < plan.shard_inputs_size(); ++i) {
		if (prior.row_counts(i) > plan.max_events())
			return;
		total += plan.row_counts(i);
		if (plan.shard_inputs(i) != prior.shard_inputs(i))
			changed += std::max(plan.row_counts(i), prior.row_counts(i));
	}
	if (changed * 10 > total * 3)
		return;
	plan.set_previous_cutoff(prior.cutoff());
	for (int i = 0; i < plan.shard_inputs_size(); ++i)
		plan.add_reuse_results(plan.shard_inputs(i) == prior.shard_inputs(i) ? root.shard_results(i) : "");
}
}  // namespace

bool ShardWork::large_plan(const Publication& pinned) const {
	if (!pinned.revision)
		return false;
	v2::PlanManifest plan;
	if (!plan.ParseFromString(RevisionStore(repo_, tenant_, job_).read(ArtifactKind::plan, pinned.digest)))
		throw InvalidSnapshot();
	return plan.algorithm() == partition::window_algorithm;
}

void ShardWork::validate_window(const v2::PlanManifest& plan, const SolveBudget& budget) const {
	auto count = plan.shard_inputs_size();
	if (!opts_.partition.large_windows || !opts_.partition.publish || !opts_.stage_results ||
	    plan.algorithm() != partition::window_algorithm || plan.tenant() != tenant_ ||
	    plan.diagnosis_id() != job_.id || plan.revision() != job_.revision || plan.cutoff() != job_.input_cutoff ||
	    plan.request_digest() != sha256_hex(job_.request.SerializeAsString()) ||
	    plan.cluster_uid() != opts_.partition.cluster_uid ||
	    plan.routing_epoch() != opts_.partition.routing_epoch || plan.max_events() != budget.max_events ||
	    plan.max_edges() != budget.max_edges || plan.max_bytes() != budget.max_input_bytes || count < 2 ||
	    count > static_cast<int>(partition::max_shards) || plan.row_counts_size() != count ||
	    plan.byte_counts_size() != count || !plan.segment_size() || plan.segment_size() > plan.max_events() ||
	    !is_lower_hex(plan.route_digest(), 64) || plan.snapshot_digest() != inventory_digest(plan) ||
	    (!plan.previous_root().empty() &&
	     (!plan.reuse_results_size() || !is_lower_hex(plan.previous_root(), 64))) ||
	    (plan.reuse_results_size() &&
	     (plan.reuse_results_size() != count || job_.revision < 2 ||
	      plan.previous_cutoff() != job_.previous_snapshot_cutoff || plan.previous_cutoff() <= 0)))
		throw InvalidSnapshot();
	size_t bytes = 0;
	for (int i = 0; i < count; ++i) {
		if (!is_lower_hex(plan.shard_inputs(i), 64) || plan.row_counts(i) > plan.max_events() ||
		    plan.byte_counts(i) > plan.max_bytes() || plan.byte_counts(i) > total_limit - bytes)
			throw InvalidSnapshot();
		bytes += plan.byte_counts(i);
	}
}

Publication ShardWork::build_leaf(const v2::PlanManifest& plan, const std::string& digest, size_t i,
                                  const SolveBudget& budget) const {
	if (budget.interrupted())
		throw PublicationError("partition_interrupted", true);
	RevisionStore store(repo_, tenant_, job_);
	if (plan.reuse_results_size() && !plan.reuse_results(i).empty()) {
		auto prev = job_;
		--prev.revision;
		prev.input_cutoff = plan.previous_cutoff();
		RevisionStore previous(repo_, tenant_, prev);
		const auto& digest_prior = plan.reuse_results(i);
		auto raw = previous.read(ArtifactKind::shard_result, digest_prior);
		v2::LeafGraph graph;
		if (!graph.ParseFromString(raw) || !partition::covers(graph, plan, i))
			throw InvalidSnapshot();
		if (!graph.evidence_digest().empty()) {
			auto evidence = previous.read(ArtifactKind::shard_input, graph.evidence_digest());
			if (store.stage(ArtifactKind::shard_input, std::move(evidence)) != graph.evidence_digest())
				throw InvalidSnapshot();
		}
		if (store.stage(ArtifactKind::shard_result, std::move(raw)) != digest_prior)
			throw InvalidSnapshot();
		return {job_.revision, job_.input_cutoff, digest_prior};
	}
	if (!plan.row_counts(i)) {
		v2::LeafGraph empty;
		empty.set_shard(i);
		empty.set_inventory(sha256_hex(""));
		if (!partition::covers(empty, plan, i))
			throw InvalidSnapshot();
		return {job_.revision, job_.input_cutoff,
		        store.stage(ArtifactKind::shard_result, empty.SerializeAsString())};
	}
	const auto key = std::format("shard/{}/{}", digest, i);
	constexpr size_t parallelism = 64;
	std::optional<LeaseHeartbeat> slot;
	if (plan.shard_inputs_size() > static_cast<int>(parallelism) && !coordinator_.lookup(key).revision) {
		auto lease = coordinator_.acquire(std::format("slot/{}/{}", digest, i % parallelism), opts_.worker_id,
		                                  opts_.lease_ttl);
		if (!lease)
			return {};
		slot.emplace(coordinator_, *lease, opts_.lease_ttl, log_);
	}
	return claim(key, budget, [&] {
		auto& reader = dynamic_cast<WindowPartitions&>(repo_);
		auto input = reader.load_partition(tenant_, job_, plan.shard_inputs_size(), plan.segment_size(), i,
		                                   plan.max_events(), plan.max_bytes());
		auto graph = partition::index_leaf(input, i, plan.segment_size(), budget);
		partition::compress_runs(input, graph, budget);
		if (!graph.runs().empty()) {
			input.clear_revision();
			graph.set_evidence_digest(store.stage(ArtifactKind::shard_input, input.SerializeAsString()));
		}
		if (slot && !slot->finish())
			throw PublicationError("partition_slot_lost", true);
		if (!partition::covers(graph, plan, i))
			throw PublicationError("partition_inventory_mismatch", true);
		return store.stage(ArtifactKind::shard_result, graph.SerializeAsString());
	});
}

std::optional<v1::WindowInput> ShardWork::large_window(const SolveBudget& budget, const Publication& frozen,
                                                       ShardReceipt& receipt, const Publication& previous) const {
	auto& reader = dynamic_cast<WindowPartitions&>(repo_);
	RevisionStore store(repo_, tenant_, job_);
	v2::PlanManifest plan;
	if (frozen.revision) {
		receipt.plan = frozen.digest;
		if (!plan.ParseFromString(store.read(ArtifactKind::plan, receipt.plan)))
			throw InvalidSnapshot();
	} else {
		size_t count = opts_.partition.shards;
		auto segment = std::max<size_t>(1, std::min<size_t>(8192, budget.max_events / 4));
		Inventory layout;
		for (;;) {
			check(budget);
			layout = reader.inventory(tenant_, job_, count, segment);
			if (layout.partitions.size() != count)
				throw InvalidSnapshot();
			size_t rows = 0, bytes = 0;
			bool overflow = false, soft = false;
			for (const auto& part : layout.partitions) {
				if (part.bytes > total_limit - bytes ||
				    part.rows > partition::max_shards * budget.max_events - rows)
					throw PublicationError("window_global_input_limit");
				rows += part.rows;
				bytes += part.bytes;
				overflow |= part.rows > budget.max_events || part.bytes > budget.max_input_bytes;
				soft |= part.rows > budget.max_events * 7 / 10 ||
				        part.bytes > budget.max_input_bytes * 7 / 10;
			}
			if (rows <= budget.max_events && bytes <= budget.max_input_bytes)
				return {};
			if (!soft || (count == partition::max_shards && !overflow))
				break;
			if (count == partition::max_shards) {
				if (segment == 1)
					throw PublicationError("window_leaf_limit");
				segment = std::max<size_t>(1, segment / 4);
			} else
				count = std::min(count * 2, partition::max_shards);
		}
		plan.set_tenant(tenant_);
		plan.set_cluster_uid(opts_.partition.cluster_uid);
		plan.set_routing_epoch(opts_.partition.routing_epoch);
		plan.set_diagnosis_id(job_.id);
		plan.set_revision(job_.revision);
		plan.set_cutoff(job_.input_cutoff);
		plan.set_request_digest(sha256_hex(job_.request.SerializeAsString()));
		plan.set_max_events(budget.max_events);
		plan.set_max_edges(budget.max_edges);
		plan.set_max_bytes(budget.max_input_bytes);
		plan.set_algorithm(partition::window_algorithm);
		plan.set_segment_size(segment);
		plan.set_policy_digest(policy_digest(budget, job_));
		plan.set_route_digest(layout.route);
		for (auto& part : layout.partitions) {
			plan.add_shard_inputs(part.digest);
			plan.add_row_counts(part.rows);
			plan.add_byte_counts(part.bytes);
		}
		plan.set_snapshot_digest(inventory_digest(plan));
		if (job_.revision > 1 && job_.previous_snapshot_cutoff > 0) {
			auto prev = job_;
			--prev.revision;
			prev.input_cutoff = job_.previous_snapshot_cutoff;
			auto rows = repo_.artifacts(tenant_, prev.id, prev.revision, prev.input_cutoff,
			                            ArtifactKind::plan, 2);
			if (!rows.empty()) {
				v2::RevisionManifest root;
				v2::PlanManifest prior;
				if (rows.size() != 1 || sha256_hex(rows[0].data) != rows[0].digest ||
				    !root.ParseFromString(rows[0].data) || root.revision() != prev.revision ||
				    root.cutoff() != prev.input_cutoff || root.diagnosis_id() != job_.id ||
				    !prior.ParseFromString(RevisionStore(repo_, tenant_, prev)
				                                   .read(ArtifactKind::plan, root.plan_digest())))
					throw InvalidSnapshot();
				reuse(root, prior, plan);
				if (plan.reuse_results_size() && !previous.root.empty())
					plan.set_previous_root(previous.root);
			}
		}
		auto pin =
		        claim(key_, budget, [&] { return store.stage(ArtifactKind::plan, plan.SerializeAsString()); });
		if (!pin.revision)
			throw PublicationError("partition_plan_unconfirmed", true);
		if (pin.digest != sha256_hex(plan.SerializeAsString()))
			throw InvalidSnapshot();
		receipt.plan = pin.digest;
	}
	validate_window(plan, budget);
	if (plan.policy_digest() != policy_digest(budget, job_))
		throw PublicationError("partition_policy_changed");
	if (!plan.previous_root().empty()) {
		if (previous.root != plan.previous_root() || previous.cutoff != plan.previous_cutoff() ||
		    previous.revision != job_.revision - 1 || !previous.valid())
			throw InvalidSnapshot();
		auto parent = job_;
		parent.input_cutoff = previous.cutoff;
		parent.revision = previous.revision;
		v2::RevisionManifest root;
		if (!root.ParseFromString(
		            RevisionStore(repo_, tenant_, parent).read(ArtifactKind::publication, previous.root)) ||
		    root.diagnosis_id() != job_.id || root.revision() != previous.revision ||
		    root.cutoff() != previous.cutoff || root.request_digest() != plan.request_digest() ||
		    root.snapshot_digest() != job_.previous_input_hash ||
		    sha256_hex(root.snapshot_digest() + root.diagnosis()) != previous.digest ||
		    root.ports_size() > 4096 || root.shard_results_size() != plan.shard_inputs_size())
			throw InvalidSnapshot();
		for (int i = 0; i < plan.shard_inputs_size(); ++i)
			if (!plan.reuse_results(i).empty() && root.shard_results(i) != plan.reuse_results(i))
				throw InvalidSnapshot();
		for (const auto& port : root.ports())
			if (!is_lower_hex(port.identity(), 64) ||
			    !receipt.frontier.finishes.emplace(port.identity(), port.finish_ns()).second)
				throw InvalidSnapshot();
	}
	partition::WindowGraph graph;
	const auto count = plan.shard_inputs_size();
	bool bounded = true;
	size_t remaining_bytes = total_limit;
	v2::RevisionManifest index;
	index.set_diagnosis_id(job_.id);
	index.set_revision(job_.revision);
	index.set_cutoff(job_.input_cutoff);
	index.set_plan_digest(receipt.plan);
	for (int i = 0; i < count; ++i) {
		remaining_bytes -= plan.byte_counts(i);
		auto pin = build_leaf(plan, receipt.plan, i, budget);
		const backoff::Policy retry{.initial = 20ms, .max = 500ms};
		for (int attempt = 0; !pin.revision && attempt < 8 && !budget.interrupted(); ++attempt) {
			if (!sleep_for(budget.stop,
			               std::min(Duration(budget.deadline - std::chrono::steady_clock::now()),
			                        retry.delay(attempt))))
				break;
			pin = build_leaf(plan, receipt.plan, i, budget);
		}
		if (!pin.revision)
			throw PublicationError("partition_result_pending", true);
		v2::LeafGraph leaf;
		if (!leaf.ParseFromString(store.read(ArtifactKind::shard_result, pin.digest)) ||
		    !partition::covers(leaf, plan, i))
			throw InvalidSnapshot();
		if (plan.reuse_results_size() && !plan.reuse_results(i).empty())
			++receipt.reused;
		if (bounded)
			bounded = graph.append(leaf, budget);
		receipt.results.push_back(pin.digest);
		index.add_shard_results(pin.digest);
	}
	check(budget);
	auto sources =
	        bounded ? graph.select(job_.request.target().source_instance(), budget) : std::vector<std::string>{};
	v1::WindowInput input;
	if (sources.empty() && bounded && job_.trace_filter.empty()) {
		input.set_tenant(tenant_);
		input.set_job_id(job_.request.job_id());
		input.set_begin_ns(job_.request.begin_ns());
		input.set_end_ns(job_.request.end_ns());
		input.set_revision(job_.revision);
		*input.mutable_target() = job_.request.target();
		if (!job_.request.round() && !budget.reference_baseline_ns &&
		    (budget.device_sources.empty() || opts_.partition.device_pages) &&
		    graph.expose(
		            input.target(), budget,
		            [&](const std::string& proof) {
			            check(budget);
			            return store.read(ArtifactKind::shard_input, proof);
		            },
		            remaining_bytes))
			receipt.folded = graph.fold(input, budget, &receipt.frontier);
	}
	if (!receipt.folded) {
		input = sources.empty() ? repo_.load(tenant_, job_, budget.max_events, budget.max_input_bytes)
		                        : reader.load_sources(tenant_, job_, sources, budget.max_events,
		                                              budget.max_input_bytes);
	}
	if (!sources.empty() && !input.truncated() && !graph.verifies(input, sources, plan.segment_size())) {
		input.set_truncated(true);
		input.mutable_stage_read()->set_fallback_reason("projection_inventory_mismatch");
	} else if ((!receipt.folded && sources.empty()) || input.truncated()) {
		input.set_truncated(true);
		input.mutable_stage_read()->set_fallback_reason(bounded ? "target_expansion_limit"
		                                                        : "partition_summary_limit");
	}
	auto final_inventory = reader.inventory(tenant_, job_, count, plan.segment_size());
	if (receipt.folded && final_inventory.has_lifetimes) {
		receipt.folded.reset();
		input.set_truncated(true);
		input.mutable_stage_read()->set_fallback_reason("unverified_resource_lifetime");
	}
	if (!matches(final_inventory, plan))
		throw PublicationError("partition_snapshot_drift", true);
	for (int i = 0; i < count; ++i) {
		auto& slice = *input.mutable_stage_read()->add_slices();
		slice.set_begin_ns(input.begin_ns());
		slice.set_end_ns(input.end_ns());
		slice.set_events(plan.row_counts(i));
		slice.set_bytes(plan.byte_counts(i));
		slice.set_digest(plan.shard_inputs(i));
	}
	receipt.write_frontier(index);
	auto raw = index.SerializeAsString();
	repo_.save_artifact(tenant_, job_.id, job_.revision, job_.input_cutoff, ArtifactKind::plan,
	                    {sha256_hex(raw), raw});
	return input;
}
}  // namespace etrace::causality
