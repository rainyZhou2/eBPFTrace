#include "graph_worker/worker.h"
#include <algorithm>
#include <format>
#include "analysis/probe_plan.h"
#include "causality/impact.h"
#include "causality/incremental.h"
#include "causality/manifest.h"
#include "causality/solver_policy.h"
#include "causality/stage_replay.h"
#include "graph_worker/batch.h"
#include "graph_worker/device_inventory.h"
#include "graph_worker/evidence_metrics.h"
#include "graph_worker/heartbeat.h"
#include "graph_worker/publication.h"
#include "graph_worker/read_coalescer.h"
#include "graph_worker/shadow.h"
#include "graph_worker/shard_work.h"
#include "graph_worker/wake_hint.h"
#include "platform/backoff.h"
#include "platform/digest.h"
#include "platform/sync.h"

namespace etrace::causality {
namespace {
using Clock = std::chrono::steady_clock;
constexpr size_t snapshot_limit = 33u << 20;
struct Metrics {
	prometheus::Counter& failures;
	prometheus::Counter& lost;
	prometheus::Counter& commits;
	prometheus::Counter& replays;
	prometheus::Counter& backlog_polls;
	prometheus::Counter& reused;
	prometheus::Counter& reused_leaves;
	prometheus::Counter& reused_ports;
	prometheus::Counter& read_bytes;
	prometheus::Counter& cpu_us;
	prometheus::Counter& read_unknown;
	prometheus::Counter& cpu_unknown;
	prometheus::Counter& saturated;
	prometheus::Gauge& pending;
	prometheus::Histogram& latency;
	prometheus::Histogram& load;
	prometheus::Histogram& solve;
	prometheus::Histogram& publish;
	prometheus::Family<prometheus::Histogram>& diagnosis_seconds;
	void timing(std::string stage, std::string status, double seconds) {
		diagnosis_seconds
		        .Add({{"stage", std::move(stage)}, {"status", std::move(status)}},
		             std::vector<double>{.001, .005, .025, .1, .5, 1, 5, 10, 30, 60, 300})
		        .Observe(seconds);
	}
	prometheus::Gauge& oldest;
	EvidenceMetrics evidence;
	explicit Metrics(telemetry::Registry& reg, const std::string& pool)
	    : failures(reg.counter("etrace_worker_failures_total")),
	      lost(reg.counter("etrace_worker_lost_leases_total")),
	      commits(reg.counter("etrace_worker_publications_total", "Publication attempts with confirmed results")),
	      replays(reg.counter("etrace_worker_publication_replays_total", "Already visible matching revisions")),
	      backlog_polls(
	              reg.counter("etrace_worker_backlog_polls_total", "Immediate polls after a confirmed batch")),
	      reused(reg.counter("etrace_worker_reused_nodes_total")),
	      reused_leaves(reg.counter("etrace_worker_reused_leaves_total")),
	      reused_ports(reg.counter("etrace_worker_reused_ports_total")),
	      read_bytes(reg.counter("etrace_worker_window_read_bytes_total")),
	      cpu_us(reg.counter("etrace_worker_dispatch_cpu_microseconds_total")),
	      read_unknown(reg.counter("etrace_worker_unmetered_reads_total")),
	      cpu_unknown(reg.counter("etrace_worker_unmetered_cpu_total")),
	      saturated(reg.counter("etrace_worker_dispatch_cost_clipped_total")),
	      pending(reg.gauge("etrace_worker_pending", "Jobs in the most recent polling batch")),
	      latency(reg.histogram("etrace_worker_run_seconds",
	                            {.005, .01, .025, .05, .1, .25, .5, 1, 2, 5, 10, 30, 60})),
	      load(reg.histogram("etrace_worker_input_seconds", {.001, .005, .025, .1, .5, 1, 5, 10, 30})),
	      solve(reg.histogram("etrace_worker_solver_seconds", {.001, .005, .025, .1, .5, 1, 5, 10, 30})),
	      publish(reg.histogram("etrace_worker_persist_seconds", {.001, .005, .025, .1, .5, 1, 5, 10, 30})),
	      diagnosis_seconds(reg.histogram_family("etrace_diagnosis_seconds")),
	      oldest(reg.gauge("etrace_oldest_pending_seconds", "Age of the oldest eligible job",
	                       {{"worker_pool", pool}})),
	      evidence(reg) {}
};

uint32_t verified_edges(const v1::Diagnosis& d) {
	return static_cast<uint32_t>(
	        std::ranges::count_if(d.edges(), [](const auto& edge) { return edge.grade() == v1::SEMANTIC; }));
}

void pin_feedback(v1::SolverPolicy& policy, const v1::Diagnosis& parent, const v1::DiagnosisRequest& child) {
	policy.set_feedback_available(true);
	policy.set_previous_unproductive_rounds(std::min(2u, parent.unproductive_rounds()));
	policy.set_previous_semantic_edges(verified_edges(parent));
	std::set<std::string> gaps;
	for (const auto& plan : parent.probe_plans()) {
		if (!child.capture_ref().empty() &&
		    plan_identifier(child.parent_id(), child.parent_revision(), plan, child.trigger().policy_epoch()) !=
		            child.capture_ref())
			continue;
		for (const auto& gap : plan.covered_gaps())
			if (gaps.size() < 64 && gap.size() <= 128)
				gaps.insert(gap);
	}
	for (const auto& gap : gaps)
		policy.add_previous_gaps(gap);
}

std::string partition_key(std::string_view tenant, const Job& job) {
	return std::format("{}:{}:{}:{}:{}", tenant, job.request.job_id(), job.request.begin_ns(), job.request.end_ns(),
	                   job.id);
}

v1::WindowInput committed_input(Repository& repo, std::string_view tenant, const Job& job, const SolveBudget& budget) {
	auto rows = repo.artifacts(tenant, job.id, job.revision, job.input_cutoff, ArtifactKind::input, 2);
	if (rows.empty())
		throw PublicationError("committed_snapshot_unavailable", true);
	v1::WindowInput input;
	if (rows.size() != 1 || rows.front().data.size() > snapshot_limit ||
	    sha256_hex(rows.front().data) != rows.front().digest || !input.ParseFromString(rows.front().data) ||
	    (input.has_manifest() && input.manifest().cutoff_ns() != job.input_cutoff) || input.revision() ||
	    input.tenant() != tenant || input.job_id() != job.request.job_id() ||
	    input.target().SerializeAsString() != job.request.target().SerializeAsString() ||
	    input.begin_ns() != job.request.begin_ns() || input.end_ns() != job.request.end_ns())
		throw InvalidSnapshot();
	size_t count = 0;
	size_t bytes = 0;
	for (const auto* events : {&input.events(), &input.lifecycle_context(), &input.sequence_context()})
		for (const auto& event : *events) {
			bytes += event.ByteSizeLong();
			if (++count > budget.max_events || bytes > budget.max_input_bytes)
				throw PublicationError("committed_snapshot_exceeds_budget");
		}
	return input;
}

enum class Visibility { missing, cancelled, confirmed, deferred };
Visibility readback(Repository& repo, std::string_view tenant, const Job& job, const v1::Diagnosis& expected) {
	auto observed = repo.diagnosis(tenant, job.id, job.revision);
	if (!observed)
		return Visibility::missing;
	if (!observed->graph_revision()) {
		if (observed->status() == "FAILED")
			return Visibility::deferred;
		if (observed->status() == "RETRYING")
			return observed->attempt() > job.attempts || observed->retry_after_ns() > unix_nano(now())
			               ? Visibility::deferred
			               : Visibility::missing;
	}
	if (observed->status() == "CANCELLED")
		return Visibility::cancelled;
	if (observed->SerializeAsString() != expected.SerializeAsString())
		throw PublicationError("publication_conflict");
	return Visibility::confirmed;
}

int64_t mono_ns(Clock::time_point tp) noexcept {
	return std::chrono::duration_cast<std::chrono::nanoseconds>(tp.time_since_epoch()).count();
}

bool process_and_confirm(std::stop_token stop, Repository& repo, LeaseCoordinator& coordinator, std::string_view tenant,
                         Job& job, SolveBudget budget, const WorkerOptions& opts, IncrementalSolver& solver,
                         Metrics& metrics, const log::Logger& log, RequestTraceRecord* trace = nullptr) {
	uint32_t next_span_id = 2;
	auto add_span = [&](RequestStage stage, Clock::time_point begin, Clock::time_point finish,
	                    uint64_t logical_b = 0, uint64_t physical_b = 0, uint32_t queries = 0,
	                    bool stats_known = false) {
		if (!trace)
			return;
		const auto t0 = mono_ns(begin);
		const auto t1 = std::max(t0, mono_ns(finish));
		trace->spans.push_back(StageSpan{
		        .stage = stage,
		        .span_id = next_span_id++,
		        .parent_id = 1,
		        .start_mono_ns = t0,
		        .end_mono_ns = t1,
		        .logical_bytes = logical_b,
		        .physical_read_bytes = physical_b,
		        .sql_queries = queries,
		        .read_stats_known = stats_known,
		});
	};
	std::optional<ShardWork> work;
	if (opts.partition.shards && !job.request.has_impact())
		work.emplace(repo, coordinator, tenant, job, opts, log);
	const auto lease_start = Clock::now();
	auto acquired = coordinator.acquire(partition_key(tenant, job), opts.worker_id, opts.lease_ttl);
	add_span(RequestStage::lease_wait, lease_start, Clock::now());
	if (!acquired) {
		if (work && !stop.stop_requested()) {
			budget.stop = stop;
			budget.deadline = Clock::now() + opts.timeout;
			work->assist(budget);
		}
		return false;
	}
	if (trace)
		trace->id.fence = acquired->fencing_token;
	LeaseHeartbeat guard(coordinator, *acquired, opts.lease_ttl, log);
	const auto committed = acquired->committed;
	if (committed.revision > job.revision)
		return false;
	const bool resuming = committed.revision == job.revision;
	const bool sealed = resuming && !committed.root.empty();
	const RevisionStore artifacts(repo, tenant, job);
	ShardReceipt receipt;
	std::string root = resuming ? committed.root : std::string{};
	if (resuming)
		job.input_cutoff = committed.cutoff;
	std::stop_source cancelled;
	std::stop_callback external(stop, [&] { cancelled.request_stop(); });
	std::stop_callback lost(guard.token(), [&] { cancelled.request_stop(); });
	budget.stop = cancelled.get_token();
	budget.deadline = Clock::now() + opts.timeout;
	const auto recovery_limit = opts.timeout * opts.max_attempts;
	auto recovery_expired = [&](Time at) { return resuming && committed.cutoff <= unix_nano(at - recovery_limit); };
	auto fail = [&](const std::exception& e, std::string_view reason, bool retryable) {
		if (stop.stop_requested())
			return;
		metrics.failures.Increment();
		log.warn("diagnosis processing failed", {{"diagnosis", job.id},
		                                         {"revision", job.revision},
		                                         {"attempt", job.attempts + 1},
		                                         {"reason", reason},
		                                         {"err", e}});
		if (!guard.finish() || !coordinator.valid(guard.lease())) {
			metrics.lost.Increment();
			return;
		}
		if (repo.cancelled(tenant, job.id) || stop.stop_requested())
			return;
		backoff::Policy policy;
		policy.initial = 1s;
		policy.max = 1min;
		const auto next = now() + policy.delay(std::min<uint32_t>(job.attempts, 10));
		const auto retry = retryable && job.attempts + 1 < opts.max_attempts && !recovery_expired(next);
		repo.fail_job(tenant, job, reason, retry ? unix_nano(next) : 0);
		if (!retry)
			coordinator.settled(guard.lease());
	};
	try {
		if (repo.cancelled(tenant, job.id)) {
			coordinator.settled(*acquired);
			return false;
		}
		const auto latest = repo.diagnosis(tenant, job.id, job.revision);
		if (latest && (latest->status() == "FAILED" || latest->status() == "CANCELLED")) {
			coordinator.settled(*acquired);
			return false;
		}
		if (latest && latest->status() == "RETRYING" &&
		    (latest->attempt() > job.attempts || latest->retry_after_ns() > unix_nano(now())))
			return false;
		const auto load_start = Clock::now();
		const auto frozen = work && !resuming ? work->discover() : Publication{};
		if (frozen.revision)
			job.input_cutoff = frozen.cutoff;
		const bool large_frozen = frozen.revision && work->large_plan(frozen);
		const bool pinned = resuming || (frozen.revision && !large_frozen);
		bool large = false;
		if (recovery_expired(now()))
			throw PublicationError("committed_recovery_timeout");
		auto input = [&] {
			if (pinned)
				return committed_input(repo, tenant, job, budget);
			for (const auto& ref : opts.references)
				if (ref.diagnosis_id == job.id && ref.revision == job.revision) {
					budget.reference_baseline_ns = ref.baseline_ns;
					budget.reference_model = ref.model;
				}
			if (!opts.device_inventory_dir.empty()) {
				budget.device_sources = inventory_at(opts.device_inventory_dir, tenant, job.request,
				                                     job.input_cutoff, std::move(budget.device_sources),
				                                     opts.partition.device_pages ? &budget : nullptr);
			}
			if (work && opts.partition.large_windows) {
				if (auto selected = work->large_window(budget, frozen, receipt, committed)) {
					large = true;
					metrics.timing(
					        "partition", "window",
					        std::chrono::duration<double>(Clock::now() - load_start).count());
					if (receipt.reused)
						metrics.reused_leaves.Increment(static_cast<double>(receipt.reused));
					return std::move(*selected);
				}
			}
			auto loaded = load_worker_window(
			        tenant, job.request, job.revision, job.input_cutoff, budget,
			        [&](int64_t begin, int64_t end, size_t max_events, size_t max_bytes) {
				        auto part = job;
				        part.request.set_begin_ns(begin);
				        part.request.set_end_ns(end);
				        if (!opts.read_coalescer)
					        return repo.load(tenant, part, max_events, max_bytes);
				        part.window_reads = nullptr;
				        WindowCacheKey cache_key{
				                .tenant = std::string(tenant),
				                .auth_digest = sha256_hex(tenant),
				                .route_epoch = opts.partition.routing_epoch,
				                .job_attempt = job.request.job_id(),
				                .begin_ns = begin,
				                .end_ns = end,
				                .target_source = job.request.target().source_instance(),
				                .target_sequence = job.request.target().sequence(),
				                .trace_filter =
				                        job.request.has_impact()
				                                ? sha256_hex(job.request.impact().SerializeAsString())
				                                : std::string{},
				                .cutoff_ns = job.input_cutoff,
				                .max_events = max_events,
				                .max_bytes = max_bytes,
				                .mode = job.request.has_impact() ? "impact" : "target",
				                .immutable_snapshot = (job.input_cutoff > 0 && end <= job.input_cutoff),
				        };
				        auto* repo_ptr = &repo;
				        std::string tenant_owned(tenant);
				        auto shared = opts.read_coalescer->load(
				                cache_key, budget.stop,
				                [repo_ptr, tenant_owned = std::move(tenant_owned),
				                 part = std::move(part), max_events,
				                 max_bytes](std::stop_token tok) -> v1::WindowInput {
					                if (tok.stop_requested())
						                throw Error("interrupted input load");
					                return repo_ptr->load(tenant_owned, part, max_events,
					                                      max_bytes);
				                });
				        if (job.window_reads) {
					        ++job.window_reads->queries;
					        job.window_reads->bytes += shared->ByteSizeLong();
				        }
				        return *shared;
			        });
			if (loaded.status == WindowRead::interrupted)
				throw Error("interrupted input load");
			if (loaded.status != WindowRead::direct) {
				const auto status = loaded.status == WindowRead::staged     ? "ok"
				                    : loaded.status == WindowRead::fallback ? "fallback"
				                                                            : "exhausted";
				metrics.timing("stage_load", status,
				               std::chrono::duration<double>(Clock::now() - load_start).count());
			}
			if (loaded.input.has_stage_read() && !loaded.input.stage_read().fallback_reason().empty())
				metrics.timing("stage_fallback", loaded.input.stage_read().fallback_reason(),
				               std::chrono::duration<double>(Clock::now() - load_start).count());
			if (loaded.status == WindowRead::exhausted)
				throw PublicationError("window_too_large");
			return std::move(loaded.input);
		}();
		if (recovery_expired(now()))
			throw PublicationError("committed_recovery_timeout");
		const auto load_end = Clock::now();
		metrics.load.Observe(std::chrono::duration<double>(load_end - load_start).count());
		metrics.timing("load", "ok", std::chrono::duration<double>(load_end - load_start).count());
		add_span(RequestStage::read_scope, load_start, load_end, input.ByteSizeLong(),
		         job.window_reads ? job.window_reads->bytes : 0,
		         job.window_reads ? static_cast<uint32_t>(job.window_reads->queries) : 0,
		         job.window_reads && job.window_reads->missing == 0 && job.window_reads->queries > 0);
		if (pinned) {
			if (!sealed && !restore_solver_policy(input, budget)) {
				const auto& policy = input.solver_policy();
				if (input.has_manifest() && verify_manifest(input) && !policy.rule_version().empty() &&
				    !policy.algorithm_version().empty() &&
				    (policy.algorithm_version() != kSolverAlgorithm ||
				     policy.rule_version() != kExecutionRules)) {
					metrics.timing(
					        "recovery", "incompatible",
					        std::chrono::duration<double>(Clock::now() - load_start).count());
					return false;
				}
				throw InvalidSnapshot();
			}
		} else {
			pin_solver_policy(input, budget);
			input.mutable_solver_policy()->set_probe_rotation_seed(job.id);
			if (job.request.round() && !job.request.parent_id().empty()) {
				const auto parent =
				        repo.diagnosis(tenant, job.request.parent_id(), job.request.parent_revision());
				if (!parent || parent->tenant() != tenant || parent->job_id() != input.job_id() ||
				    parent->graph_revision() != job.request.parent_revision() ||
				    parent->round() + 1 != job.request.round() || parent->status() != "PARTIAL")
					throw PublicationError("followup_parent_unavailable", true);
				pin_feedback(*input.mutable_solver_policy(), *parent, job.request);
			}
		}
		if (static_cast<size_t>(input.solver_policy().devices_size()) > kDeviceSourceLimit &&
		    input.solver_policy().ByteSizeLong() > budget.max_input_bytes)
			throw PublicationError("device_registry_limit");
		if (!pinned)
			seal_snapshot(input, job.input_cutoff);
		input.clear_revision();
		if (input.ByteSizeLong() > snapshot_limit)
			throw PublicationError("snapshot_size_limit");
		auto bytes = input.SerializeAsString();
		auto fingerprint = sha256_hex(bytes);
		bool same_facts = false;
		if (!pinned && job.previous_snapshot_cutoff > 0 && !job.previous_input_hash.empty()) {
			input.mutable_manifest()->set_cutoff_ns(job.previous_snapshot_cutoff);
			same_facts = sha256_hex(input.SerializeAsString()) == job.previous_input_hash;
			input.mutable_manifest()->set_cutoff_ns(job.input_cutoff);
		}
		input.set_revision(job.revision);
		if (budget.interrupted())
			throw Error("interrupted input load");
		bool changed = !same_facts && fingerprint != job.previous_input_hash;
		if (pinned && !changed)
			throw PublicationError("committed_digest_mismatch");
		v1::Diagnosis diagnosis;
		std::string digest;
		Clock::time_point persist_start;
		const bool distributed =
		        work && !resuming && !large &&
		        (frozen.revision || static_cast<size_t>(input.events_size()) >= opts.partition.min_events);
		if (changed) {
			if (sealed) {
				diagnosis = artifacts.recover(committed, input, fingerprint);
			} else {
				const auto solve_start = Clock::now();
				if (job.request.has_impact()) {
					if (job.input_cutoff != job.request.impact().input_cutoff_ns() ||
					    job.revision != 1)
						throw PublicationError("invalid_impact_revision");
					diagnosis = solve_impact(input, job.request.impact(), budget);
				} else if (receipt.folded) {
					metrics.reused_ports.Increment(static_cast<double>(receipt.frontier.reused));
					diagnosis = std::move(*receipt.folded);
					*diagnosis.mutable_stage_read() = input.stage_read();
					metrics.timing(
					        "partition", "folded",
					        std::chrono::duration<double>(Clock::now() - load_start).count());
				} else if (distributed) {
					if (!pinned) {
						repo.save_artifact(tenant, job.id, job.revision, job.input_cutoff,
						                   ArtifactKind::input,
						                   {fingerprint, std::move(bytes)});
						auto rows = repo.artifacts(tenant, job.id, job.revision,
						                           job.input_cutoff, ArtifactKind::input, 2);
						if (rows.empty())
							throw PublicationError("partition_snapshot_unavailable", true);
						if (rows.size() != 1 || rows.front().digest != fingerprint ||
						    sha256_hex(rows.front().data) != fingerprint)
							throw InvalidSnapshot();
					}
					partition::Trial comparison{opts.partition.shards};
					comparison.publish = opts.partition.publish;
					comparison.dispatch = [&](const auto& graph, size_t target, auto owners,
					                          const auto& limits, auto& trial) {
						return work->evaluate(graph, target, owners, limits, trial, fingerprint,
						                      receipt);
					};
					diagnosis = partition::compare(input, budget, comparison);
					metrics.timing(
					        "partition", std::string(partition::describe(comparison.status)),
					        std::chrono::duration<double>(Clock::now() - solve_start).count());
					if (comparison.status != partition::Status::ok &&
					    (frozen.revision || !receipt.plan.empty()))
						throw PublicationError("partition_semantic_conflict",
						                       budget.interrupted());
				} else {
					diagnosis = solver.solve(input, budget);
					metrics.reused.Increment(static_cast<double>(solver.reused_nodes()));
				}
				const auto solve_end = Clock::now();
				add_span(RequestStage::solve, solve_start, solve_end);
				metrics.solve.Observe(std::chrono::duration<double>(solve_end - solve_start).count());
				metrics.timing(
				        "solve",
				        budget.interrupted()
				                ? "interrupted"
				                : (diagnosis.status() == "COMPLETE"
				                           ? "ok"
				                           : (diagnosis.status() == "PARTIAL" ? "partial" : "failed")),
				        std::chrono::duration<double>(solve_end - solve_start).count());
				if (budget.interrupted())
					throw Error("solve interrupted");
				diagnosis.set_snapshot_ref(fingerprint);
				if (input.has_manifest()) {
					*diagnosis.mutable_manifest() = input.manifest();
					diagnosis.set_snapshot_state("pinned");
					diagnosis.set_snapshot_expires_at_ns(
					        repo.snapshot_expiration(job.input_cutoff));
				}
				diagnosis.set_parent_id(job.request.parent_id());
				diagnosis.set_capture_ref(job.request.capture_ref());
				diagnosis.set_parent_revision(job.request.parent_revision());
				diagnosis.set_round(job.request.round());
				resolve_probe_trials(diagnosis, input, job.request);
				if (diagnosis.status() == "COMPLETE" || diagnosis.unproductive_rounds() >= 2 ||
				    job.request.round() >= 3 ||
				    (job.request.trigger_deadline_ns() &&
				     job.request.trigger_deadline_ns() <= job.input_cutoff)) {
					diagnosis.clear_suggested_probe_plan();
					diagnosis.clear_probe_plans();
				}
			}
			digest = sha256_hex(fingerprint + diagnosis.SerializeAsString());
			if (resuming && digest != committed.digest)
				throw PublicationError("committed_digest_mismatch");
			const auto state = readback(repo, tenant, job, diagnosis);
			if (state != Visibility::missing) {
				if (state == Visibility::confirmed) {
					metrics.replays.Increment();
					if (opts.shadow)
						opts.shadow->offer(input, job.request.has_impact()
						                                  ? &job.request.impact()
						                                  : nullptr);
				}
				if (state != Visibility::deferred)
					coordinator.settled(*acquired);
				return false;
			}
			if (budget.interrupted())
				throw Error("snapshot save interrupted");
			persist_start = Clock::now();
			if (!resuming && !distributed)
				repo.save_artifact(tenant, job.id, job.revision, job.input_cutoff, ArtifactKind::input,
				                   {fingerprint, std::move(bytes)});
			if (!resuming && opts.stage_results)
				root = artifacts.seal(diagnosis, receipt);
			add_span(RequestStage::save_input, persist_start, Clock::now());
		}
		if (!guard.finish()) {
			metrics.lost.Increment();
			return false;
		}
		const auto& lease = guard.lease();
		if (stop.stop_requested() || repo.cancelled(tenant, job.id))
			return false;
		if (budget.interrupted())
			throw Error("publication timed out");
		if (changed) {
			bool confirmed = false;
			const auto commit_start = Clock::now();
			try {
				confirmed = coordinator.commit(lease, {job.revision, job.input_cutoff, digest, root});
			} catch (const std::exception&) {
				add_span(RequestStage::commit, commit_start, Clock::now());
				metrics.lost.Increment();
				log.warn("publication CAS unconfirmed",
				         {{"diagnosis", job.id}, {"revision", job.revision}});
				return false;
			}
			add_span(RequestStage::commit, commit_start, Clock::now());
			if (!confirmed) {
				metrics.lost.Increment();
				log.warn("diagnosis publication rejected",
				         {{"diagnosis", job.id}, {"revision", job.revision}});
				return false;
			}
		}
		if (stop.stop_requested() || repo.cancelled(tenant, job.id) || !coordinator.valid(lease)) {
			metrics.lost.Increment();
			return false;
		}
		if (budget.interrupted() || recovery_expired(now()))
			throw Error("publication timed out");
		const auto publish_call_start = Clock::now();
		try {
			repo.publish(tenant, job, diagnosis, same_facts ? job.previous_input_hash : fingerprint);
		} catch (const RequestConflict&) {
			add_span(RequestStage::publish, publish_call_start, Clock::now());
			throw;
		} catch (const std::exception& e) {
			add_span(RequestStage::publish, publish_call_start, Clock::now());
			if (!changed)
				throw;
			log.warn("publication acknowledgement unavailable",
			         {{"diagnosis", job.id}, {"revision", job.revision}, {"err", e}});
		}
		add_span(RequestStage::publish, publish_call_start, Clock::now());
		if (!changed)
			return false;
		const auto read_start = Clock::now();
		const auto state = readback(repo, tenant, job, diagnosis);
		const auto read_end = Clock::now();
		add_span(RequestStage::readback, read_start, read_end);
		metrics.timing("visibility", state == Visibility::confirmed ? "ok" : "unconfirmed",
		               std::chrono::duration<double>(read_end - read_start).count());
		if (state == Visibility::missing)
			throw PublicationError("publication_unconfirmed", true);
		if (state == Visibility::confirmed) {
			metrics.commits.Increment();
			metrics.evidence.observe(diagnosis, input);
			if (opts.shadow)
				opts.shadow->offer(input, job.request.has_impact() ? &job.request.impact() : nullptr);
			metrics.publish.Observe(std::chrono::duration<double>(Clock::now() - persist_start).count());
			metrics.timing("publish", "ok",
			               std::chrono::duration<double>(Clock::now() - persist_start).count());
		}
		if (state != Visibility::deferred)
			coordinator.settled(lease);
		return state == Visibility::confirmed;
	} catch (const InvalidSnapshot& e) {
		fail(e, "committed_snapshot_invalid", false);
	} catch (const SnapshotRetentionExceeded& e) {
		fail(e, "committed_snapshot_beyond_retention", false);
	} catch (const RequestConflict& e) {
		fail(e, "publication_conflict", false);
	} catch (const PublicationError& e) {
		fail(e, e.what(), e.retryable);
	} catch (const std::exception& e) {
		fail(e, Clock::now() >= budget.deadline ? "diagnosis_timeout" : "processing_failed", true);
	}
	return false;
}
}  // namespace

void run_worker(std::stop_token stop, Repository& repository, LeaseCoordinator& coordinator, std::string_view tenant,
                Duration interval, const SolveBudget& budget, const WorkerOptions& opts, const log::Logger& log) {
	const std::string tenant_owned(tenant);
	telemetry::Registry fallback(false);
	Metrics metrics(opts.registry ? *opts.registry : fallback, opts.pool);
	const bool use_slot_pool = opts.slot_refill && opts.task_concurrency > 1;
	std::optional<WorkerBatch> batch;
	std::optional<WorkerSlotPool> slot_pool;
	if (use_slot_pool) {
		slot_pool.emplace(opts.task_concurrency, opts.cost_scheduling);
	} else {
		batch.emplace(opts.task_concurrency, opts.cost_scheduling);
	}
	AdaptivePollConfig poll_cfg = opts.adaptive_poll;
	if (poll_cfg.enabled && poll_cfg.idle_cap < poll_cfg.active_interval)
		poll_cfg.idle_cap = interval;
	AdaptivePoller poller(poll_cfg);
	auto wait_next = [&](Duration delay) {
		if (opts.wake_hints != nullptr) {
			(void)opts.wake_hints->wait_or_sleep(stop, tenant_owned, delay);
		} else {
			sleep_for(stop, delay);
		}
	};
	constexpr size_t max_backlog_polls = 3;
	size_t backlog_polls = 0;
	while (!stop.stop_requested()) {
		bool had_poll_pressure = false;
		size_t found_count = 0;
		size_t confirmed_count = 0;
		try {
			auto jobs = repository.pending(tenant_owned, opts.batch_limit);
			found_count = jobs.size();
			metrics.pending.Set(static_cast<double>(jobs.size()));
			const auto oldest = jobs.empty() ? 0 : jobs.front().oldest_pending_ns;
			metrics.oldest.Set(
			        oldest > 0 ? std::max(0., static_cast<double>(unix_nano(now()) - oldest) / 1e9) : 0.);
			const auto dequeued = Clock::now();
			auto execute_job = [&, dequeued, tenant_owned](Job& job, IncrementalSolver& solver) {
				auto started = Clock::now();
				const double local_queue = std::chrono::duration<double>(started - dequeued).count();
				metrics.timing("queue_after_poll", "ok", local_queue);
				if (job.queued_ns >= 0)
					metrics.timing("queue", "ok",
					               static_cast<double>(job.queued_ns) / 1e9 + local_queue);
				bool published = false;
				bool failed = false;
				std::optional<RequestTraceRecord> trace;
				if (opts.slow_window_ring != nullptr) {
					const auto base_ns = mono_ns(dequeued);
					const auto run_ns = mono_ns(started);
					trace.emplace(RequestTraceRecord{
					        .id = {.tenant_hash = sha256_hex(tenant_owned),
					               .job_attempt = job.request.job_id(),
					               .diagnosis_id = job.id,
					               .revision = job.revision,
					               .input_cutoff = job.input_cutoff,
					               .attempt_no = job.attempts,
					               .worker_instance = opts.worker_id},
					        .total_start_mono_ns = base_ns,
					        .spans = {StageSpan{.stage = RequestStage::queue,
					                            .span_id = 1,
					                            .start_mono_ns = base_ns,
					                            .end_mono_ns = std::max(base_ns, run_ns)}},
					});
				}
				try {
					published = process_and_confirm(stop, repository, coordinator, tenant_owned,
					                                job, budget, opts, solver, metrics, log,
					                                trace ? &*trace : nullptr);
				} catch (const std::exception& e) {
					failed = true;
					metrics.failures.Increment();
					log.warn("worker coordination failed", {{"diagnosis", job.id}, {"err", e}});
				}
				const auto ended = Clock::now();
				const double elapsed_s = std::chrono::duration<double>(ended - started).count();
				if (trace && opts.slow_window_ring != nullptr) {
					trace->total_end_mono_ns = std::max(trace->total_start_mono_ns, mono_ns(ended));
					trace->failed = failed;
					opts.slow_window_ring->record(std::move(*trace));
				}
				metrics.timing("total", published ? "published" : "deferred", elapsed_s);
				metrics.latency.Observe(elapsed_s);
				return published;
			};
			const auto confirmed = use_slot_pool ? slot_pool->submit_available(jobs, execute_job)
			                                     : batch->run(stop, jobs, execute_job);
			confirmed_count = confirmed;
			if (opts.cost_scheduling.enabled) {
				const auto usage = use_slot_pool ? slot_pool->consume_usage() : batch->usage();
				metrics.read_bytes.Increment(usage.read_bytes);
				metrics.cpu_us.Increment(usage.thread_cpu_us);
				metrics.read_unknown.Increment(usage.missing_reads);
				metrics.cpu_unknown.Increment(usage.missing_cpu);
				metrics.saturated.Increment(usage.saturated);
			}
			if (!opts.adaptive_poll.enabled && confirmed >= std::max<size_t>(1, opts.batch_limit / 2) &&
			    backlog_polls < max_backlog_polls && !stop.stop_requested()) {
				++backlog_polls;
				metrics.backlog_polls.Increment();
				continue;
			}
		} catch (const std::exception& e) {
			had_poll_pressure = true;
			metrics.failures.Increment();
			log.warn("diagnosis polling failed", {{"err", e}});
		}
		backlog_polls = 0;
		if (opts.adaptive_poll.enabled) {
			const auto delay = poller.next_delay({.found = found_count,
			                                      .confirmed = confirmed_count,
			                                      .batch_limit = opts.batch_limit,
			                                      .backend_pressure = had_poll_pressure});
			if (delay <= Duration(0) && !stop.stop_requested()) {
				metrics.backlog_polls.Increment();
				continue;
			}
			wait_next(delay);
		} else {
			wait_next(interval);
		}
	}
	if (slot_pool) {
		slot_pool->drain();
	}
}

void run_worker(std::stop_token stop, Repository& repository, std::string_view tenant, Duration interval,
                const SolveBudget& budget, const log::Logger& log) {
	LocalLeaseCoordinator local;
	run_worker(stop, repository, local, tenant, interval, budget, WorkerOptions{}, log);
}
}  // namespace etrace::causality
