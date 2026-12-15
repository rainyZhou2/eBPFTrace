#include "graph_worker/worker.h"
#include <algorithm>
#include <format>
#include "causality/incremental.h"
#include "graph_worker/heartbeat.h"
#include "platform/backoff.h"
#include "platform/digest.h"
#include "platform/sync.h"

namespace etrace::causality {
namespace {
using Clock = std::chrono::steady_clock;
struct Metrics {
	prometheus::Counter& failures;
	prometheus::Counter& lost;
	prometheus::Counter& commits;
	prometheus::Counter& reused;
	prometheus::Gauge& pending;
	prometheus::Histogram& latency;
	explicit Metrics(telemetry::Registry& reg)
	    : failures(reg.counter("etrace_worker_failures_total")),
	      lost(reg.counter("etrace_worker_lost_leases_total")),
	      commits(reg.counter("etrace_worker_publications_total")),
	      reused(reg.counter("etrace_worker_reused_nodes_total")),
	      pending(reg.gauge("etrace_worker_pending", "Jobs in the most recent polling batch")),
	      latency(reg.histogram("etrace_worker_run_seconds",
	                            {.005, .01, .025, .05, .1, .25, .5, 1, 2, 5, 10, 30, 60})) {}
};

std::string partition_key(std::string_view tenant, const Job& job) {
	return std::format("{}:{}:{}:{}:{}", tenant, job.request.job_id(), job.request.begin_ns(), job.request.end_ns(),
	                   job.id);
}

v1::WindowInput get_window(Repository& repo, std::string_view tenant, const Job& job, const SolveBudget& budget,
                           bool committed) {
	if (committed) {
		auto rows = repo.artifacts(tenant, job.id, job.revision, job.input_cutoff, ArtifactKind::input, 2);
		if (!rows.empty()) {
			v1::WindowInput input;
			if (rows.size() != 1 || !input.ParseFromString(rows.front().data) || input.tenant() != tenant ||
			    input.job_id() != job.request.job_id() ||
			    input.target().SerializeAsString() != job.request.target().SerializeAsString() ||
			    input.begin_ns() != job.request.begin_ns() || input.end_ns() != job.request.end_ns())
				throw Error("ambiguous committed snapshot");
			input.set_revision(job.revision);
			return input;
		}
	}
	return repo.load(tenant, job, budget.max_events, budget.max_input_bytes);
}

void process(std::stop_token stop, Repository& repo, LeaseCoordinator& coordinator, std::string_view tenant, Job& job,
             SolveBudget budget, const WorkerOptions& opts, IncrementalSolver& solver, Metrics& metrics,
             const log::Logger& log) {
	auto acquired = coordinator.acquire(partition_key(tenant, job), opts.worker_id, opts.lease_ttl);
	if (!acquired)
		return;
	LeaseHeartbeat guard(coordinator, *acquired, opts.lease_ttl, log);
	const auto committed = acquired->committed;
	if (committed.revision > job.revision)
		return;
	const bool resuming = committed.revision == job.revision;
	if (resuming)
		job.input_cutoff = committed.cutoff;
	std::stop_source cancelled;
	std::stop_callback external(stop, [&] { cancelled.request_stop(); });
	std::stop_callback lost(guard.token(), [&] { cancelled.request_stop(); });
	budget.stop = cancelled.get_token();
	budget.deadline = Clock::now() + opts.timeout;
	try {
		if (repo.cancelled(tenant, job.id))
			return;
		auto input = get_window(repo, tenant, job, budget, resuming);
		input.clear_revision();
		auto bytes = input.SerializeAsString();
		auto fingerprint = sha256_hex(bytes);
		input.set_revision(job.revision);
		if (budget.interrupted())
			throw Error("interrupted input load");
		bool changed = fingerprint != job.previous_input_hash;
		if (resuming && !changed)
			throw Error("committed snapshot changed");
		v1::Diagnosis diagnosis;
		if (changed) {
			for (const auto& ref : opts.references)
				if (ref.diagnosis_id == job.id && ref.revision == job.revision) {
					budget.reference_baseline_ns = ref.baseline_ns;
					budget.reference_model = ref.model;
				}
			diagnosis = solver.solve(input, budget);
			if (budget.interrupted())
				throw Error("solve interrupted");
			diagnosis.set_parent_id(job.request.parent_id());
			diagnosis.set_round(job.request.round());
			if (job.request.round() >= 3 || (job.request.trigger_deadline_ns() &&
			                                 job.request.trigger_deadline_ns() <= job.input_cutoff)) {
				diagnosis.clear_suggested_probe_plan();
				diagnosis.clear_probe_plans();
			}
			metrics.reused.Increment(static_cast<double>(solver.reused_nodes()));
			if (!resuming)
				repo.save_artifact(tenant, job.id, job.revision, job.input_cutoff, ArtifactKind::input,
				                   {fingerprint, std::move(bytes)});
		}
		if (!guard.finish()) {
			metrics.lost.Increment();
			return;
		}
		const auto& lease = guard.lease();
		if (stop.stop_requested() || repo.cancelled(tenant, job.id))
			return;
		if (budget.interrupted())
			throw Error("publication timed out");
		if (changed) {
			const auto digest = sha256_hex(fingerprint + diagnosis.SerializeAsString());
			if (!coordinator.commit(lease, {job.revision, job.input_cutoff, digest})) {
				metrics.lost.Increment();
				log.warn("diagnosis publication rejected",
				         {{"diagnosis", job.id}, {"revision", job.revision}});
				return;
			}
		}
		if (!stop.stop_requested() && coordinator.valid(lease)) {
			repo.publish(tenant, job, diagnosis, fingerprint);
			if (changed)
				metrics.commits.Increment();
		} else
			metrics.lost.Increment();
	} catch (const std::exception& e) {
		if (stop.stop_requested())
			return;
		metrics.failures.Increment();
		log.warn("diagnosis processing failed",
		         {{"diagnosis", job.id}, {"attempt", job.attempts + 1}, {"err", e}});
		if (!guard.finish()) {
			metrics.lost.Increment();
			return;
		}
		if (!coordinator.valid(guard.lease()) || repo.cancelled(tenant, job.id))
			return;
		backoff::Policy policy;
		policy.initial = 1s;
		policy.max = 1min;
		const auto retry = job.attempts + 1 >= opts.max_attempts
		                           ? 0
		                           : unix_nano(now() + policy.delay(std::min<uint32_t>(job.attempts, 10)));
		repo.fail_job(tenant, job, Clock::now() >= budget.deadline ? "diagnosis_timeout" : "processing_failed",
		              retry);
	}
}
}  // namespace

void run_worker(std::stop_token stop, Repository& repository, LeaseCoordinator& coordinator, std::string_view tenant,
                Duration interval, const SolveBudget& budget, const WorkerOptions& opts, const log::Logger& log) {
	telemetry::Registry fallback(false);
	Metrics metrics(opts.registry ? *opts.registry : fallback);
	IncrementalSolver solver;
	while (!stop.stop_requested()) {
		try {
			auto jobs = repository.pending(tenant, opts.batch_limit);
			metrics.pending.Set(static_cast<double>(jobs.size()));
			for (auto& job : jobs) {
				if (stop.stop_requested())
					break;
				auto started = Clock::now();
				try {
					process(stop, repository, coordinator, tenant, job, budget, opts, solver,
					        metrics, log);
				} catch (const std::exception& e) {
					metrics.failures.Increment();
					log.warn("worker coordination failed", {{"diagnosis", job.id}, {"err", e}});
				}
				metrics.latency.Observe(std::chrono::duration<double>(Clock::now() - started).count());
			}
		} catch (const std::exception& e) {
			metrics.failures.Increment();
			log.warn("diagnosis polling failed", {{"err", e}});
		}
		sleep_for(stop, interval);
	}
}

void run_worker(std::stop_token stop, Repository& repository, std::string_view tenant, Duration interval,
                const SolveBudget& budget, const log::Logger& log) {
	LocalLeaseCoordinator local;
	run_worker(stop, repository, local, tenant, interval, budget, WorkerOptions{}, log);
}
}  // namespace etrace::causality
