#include "graph_worker/shard_work.h"

#include <format>
#include "causality/partition/window_graph.h"
#include "graph_worker/heartbeat.h"
#include "platform/backoff.h"
#include "platform/digest.h"
#include "platform/hex.h"
#include "platform/sync.h"

namespace etrace::causality {
namespace {
constexpr auto version = "dag-boundary-v1";
constexpr size_t max_shard_bytes = 8u << 20;
std::string shard_key(const std::string& plan, size_t index) {
	return std::format("shard/{}/{}", plan, index);
}
}  // namespace

ShardWork::ShardWork(Repository& repo, LeaseCoordinator& coordinator, std::string_view tenant, const Job& job,
                     const WorkerOptions& opts, const log::Logger& log)
    : repo_(repo),
      coordinator_(coordinator),
      tenant_(tenant),
      job_(job),
      opts_(opts),
      log_(log),
      key_(std::format("plan/{}/{}/{}", sha256_hex(tenant), job.id, job.revision)) {
	if (opts.partition.large_windows)
		key_ += "/" + std::to_string(job.previous_cutoff);
}

Publication ShardWork::discover() const {
	auto pinned = coordinator_.lookup(key_);
	if (pinned.revision && (!pinned.valid() || pinned.revision != job_.revision))
		throw InvalidSnapshot();
	return pinned;
}

void ShardWork::check(const SolveBudget& budget) const {
	if (budget.interrupted() || repo_.cancelled(tenant_, job_.id))
		throw PublicationError("partition_interrupted", true);
}

Publication ShardWork::claim(const std::string& key, const SolveBudget& budget,
                             const std::function<std::string()>& compute) const {
	if (budget.interrupted())
		throw PublicationError("partition_interrupted", true);
	auto previous = coordinator_.lookup(key);
	if (!previous.revision) {
		auto acquired = coordinator_.acquire(key, opts_.worker_id, opts_.lease_ttl);
		if (!acquired)
			return {};
		LeaseHeartbeat guard(coordinator_, *acquired, opts_.lease_ttl, log_);
		previous = acquired->committed;
		if (!previous.revision) {
			check(budget);
			previous = {job_.revision, job_.input_cutoff, compute()};
			check(budget);
			if (!guard.finish() || budget.interrupted() || !coordinator_.commit(guard.lease(), previous))
				return {};
		}
	}
	if (!previous.valid() || previous.revision != job_.revision || previous.cutoff != job_.input_cutoff)
		throw InvalidSnapshot();
	return previous;
}

Publication ShardWork::process(const v2::PlanManifest& plan, const std::string& digest, size_t index,
                               const SolveBudget& budget) const {
	return claim(shard_key(digest, index), budget, [&] {
		RevisionStore artifacts(repo_, tenant_, job_);
		const auto& hash = plan.shard_inputs(index);
		v2::ShardInput part;
		auto bytes = artifacts.read(ArtifactKind::shard_input, hash);
		if (bytes.size() > max_shard_bytes || !part.ParseFromString(bytes) || part.shard() != index ||
		    part.snapshot_digest() != plan.snapshot_digest())
			throw InvalidSnapshot();
		auto result = partition::resolve(part, plan.node_count(), digest, hash, budget);
		if (result.plan_digest() != digest || result.ByteSizeLong() > max_shard_bytes)
			throw PublicationError("partition_resolution_failed", budget.interrupted());
		return artifacts.stage(ArtifactKind::shard_result, result.SerializeAsString());
	});
}

void ShardWork::assist(SolveBudget budget) const {
	const auto pinned = discover();
	if (!pinned.revision || budget.interrupted())
		return;
	Job job = job_;
	job.input_cutoff = pinned.cutoff;
	RevisionStore artifacts(repo_, tenant_, job);
	v2::PlanManifest plan;
	const auto& cfg = opts_.partition;
	if (!plan.ParseFromString(artifacts.read(ArtifactKind::plan, pinned.digest)))
		throw InvalidSnapshot();
	if (plan.algorithm() == partition::window_algorithm) {
		ShardWork worker(repo_, coordinator_, tenant_, job, opts_, log_);
		worker.validate_window(plan, budget);
		for (int i = plan.shard_inputs_size() - 1; i >= 0 && !budget.interrupted(); --i) {
			if (!plan.row_counts(i) || (plan.reuse_results_size() && !plan.reuse_results(i).empty()))
				continue;
			if (coordinator_.lookup(shard_key(pinned.digest, i)).revision)
				continue;
			if (worker.build_leaf(plan, pinned.digest, i, budget).revision)
				break;
		}
		return;
	}
	if (plan.tenant() != tenant_ || plan.diagnosis_id() != job.id || plan.revision() != job.revision ||
	    plan.cutoff() != job.input_cutoff || plan.request_digest() != sha256_hex(job.request.SerializeAsString()) ||
	    plan.cluster_uid() != cfg.cluster_uid || plan.routing_epoch() != cfg.routing_epoch ||
	    plan.algorithm() != version || !is_lower_hex(plan.snapshot_digest(), 64) ||
	    plan.shard_inputs_size() != static_cast<int>(cfg.shards) || plan.max_events() > budget.max_events ||
	    plan.max_edges() > budget.max_edges || plan.max_bytes() > budget.max_input_bytes || !plan.node_count() ||
	    plan.node_count() > budget.max_events + budget.max_edges || plan.edge_count() > budget.max_edges)
		throw InvalidSnapshot();
	budget.max_events = plan.max_events();
	budget.max_edges = plan.max_edges();
	ShardWork work(repo_, coordinator_, tenant_, job, opts_, log_);
	for (size_t i = cfg.shards; i && !budget.interrupted(); --i) {
		const auto key = shard_key(pinned.digest, i - 1);
		if (coordinator_.lookup(key).revision)
			continue;
		if (work.process(plan, pinned.digest, i - 1, budget).revision)
			break;
	}
}

Path ShardWork::evaluate(const std::vector<DagNode>& graph, size_t target, std::span<const size_t> owners,
                         const SolveBudget& budget, partition::Trial& trial, const std::string& snapshot,
                         ShardReceipt& receipt) const {
	check(budget);
	auto parts = partition::split(graph, owners, trial.shards, snapshot, budget);
	if (parts.empty())
		throw PublicationError("partition_budget_exceeded");
	RevisionStore artifacts(repo_, tenant_, job_);
	v2::PlanManifest plan;
	plan.set_tenant(tenant_);
	plan.set_cluster_uid(opts_.partition.cluster_uid);
	plan.set_routing_epoch(opts_.partition.routing_epoch);
	plan.set_diagnosis_id(job_.id);
	plan.set_revision(job_.revision);
	plan.set_cutoff(job_.input_cutoff);
	plan.set_snapshot_digest(snapshot);
	plan.set_request_digest(sha256_hex(job_.request.SerializeAsString()));
	plan.set_node_count(graph.size());
	for (const auto& node : graph)
		plan.set_edge_count(plan.edge_count() + node.prerequisites.size());
	plan.set_max_events(budget.max_events);
	plan.set_max_edges(budget.max_edges);
	plan.set_max_bytes(budget.max_input_bytes);
	plan.set_algorithm(version);
	size_t bytes = 0;
	for (auto& part : parts) {
		bytes += part.ByteSizeLong();
		if (bytes > max_shard_bytes || budget.interrupted())
			throw PublicationError("partition_input_limit");
		plan.add_shard_inputs(sha256_hex(part.SerializeAsString()));
	}
	const auto expected = sha256_hex(plan.SerializeAsString());
	auto pinned = claim(key_, budget, [&] {
		for (auto& part : parts) {
			if (budget.interrupted())
				throw PublicationError("partition_interrupted", true);
			artifacts.stage(ArtifactKind::shard_input, part.SerializeAsString());
		}
		return artifacts.stage(ArtifactKind::plan, plan.SerializeAsString());
	});
	if (!pinned.revision)
		throw PublicationError("partition_plan_unconfirmed", true);
	if (pinned.digest != expected || artifacts.read(ArtifactKind::plan, expected) != plan.SerializeAsString())
		throw PublicationError("partition_plan_conflict");
	receipt.plan = expected;
	std::vector<v2::ShardResult> results(parts.size());
	for (size_t i = 0; i < parts.size(); ++i) {
		auto pin = process(plan, expected, i, budget);
		const backoff::Policy backoff{.initial = 20ms, .max = 500ms};
		for (int attempt = 0; !pin.revision && attempt < 8 && !budget.interrupted(); ++attempt) {
			const auto remaining = budget.deadline - std::chrono::steady_clock::now();
			if (remaining <= 0s ||
			    !sleep_for(budget.stop, std::min(Duration(remaining), backoff.delay(attempt))))
				break;
			pin = process(plan, expected, i, budget);
		}
		if (!pin.revision)
			throw PublicationError("partition_result_pending", true);
		auto& result = results[i];
		if (!result.ParseFromString(artifacts.read(ArtifactKind::shard_result, pin.digest)) ||
		    result.shard() != i || result.input_digest() != plan.shard_inputs(i) ||
		    result.plan_digest() != expected)
			throw InvalidSnapshot();
		receipt.results.push_back(pin.digest);
	}
	check(budget);
	return partition::merge(graph, target, owners, results, budget, trial);
}
}  // namespace etrace::causality
