#include "graph_worker/worker.h"
#include <algorithm>
#include <format>
#include "analysis/probe_plan.h"
#include "causality/impact.h"
#include "causality/incremental.h"
#include "causality/manifest.h"
#include "causality/solver_policy.h"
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
	prometheus::Counter& replays;
	prometheus::Counter& backlog_polls;
	prometheus::Counter& reused;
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
	prometheus::Family<prometheus::Counter>& gaps;
	prometheus::Family<prometheus::Counter>& coverage;
	prometheus::Family<prometheus::Counter>& closure;
	void observe(const v1::Diagnosis& d, const v1::WindowInput& input) {
		std::map<std::tuple<std::string_view, uint64_t, uint64_t>, std::string> ops;
		for (auto& event : input.events())
			if (event.has_collective()) {
				const auto& c = event.collective();
				auto op = c.operation().name();
				std::erase_if(op, [](char ch) { return ch == '_' || ch == '-'; });
				for (char& ch : op)
					if (ch >= 'A' && ch <= 'Z')
						ch += 'a' - 'A';
				static const std::set<std::string> known{
				        "allreduce", "broadcast", "reducescatter", "reduce",  "allgather", "alltoall",
				        "send",      "recv",      "gather",        "scatter", "barrier"};
				ops[{c.group_uuid(), c.membership_epoch(), c.sequence()}] =
				        known.contains(op) ? op : "other";
			}
		for (auto& g : d.evidence_gaps()) {
			auto provider = g.required_providers().empty()              ? "unknown"
			                : g.required_providers(0) == "etrace-linux" ? "linux"
			                                                            : "other";
			auto reason = g.code().starts_with("missing_")                 ? "missing"
			              : g.code().find("budget") != std::string::npos   ? "budget"
			              : g.code().find("clock") != std::string::npos    ? "clock"
			              : g.code().find("conflict") != std::string::npos ? "conflict"
			                                                               : "unverified";
			gaps.Add({{"provider", provider}, {"reason", reason}}).Increment();
		}
		for (auto& c : d.coverage_assessments())
			coverage.Add({{"activity_class", c.scope().kind() == "gpu_partition" ? "gpu_partition" : "gpu"},
			              {"state", c.state()}})
			        .Increment();
		for (auto& c : d.collectives()) {
			auto count = c.phases_size() + c.missing_ranks_size();
			auto op = ops.find({c.group_uuid(), c.membership_epoch(), c.sequence()});
			closure.Add({{"operation", op == ops.end() ? "unknown" : op->second},
			             {"state",
			              c.descriptor_conflict() ? "conflict" : (c.incomplete() ? "partial" : "closed")},
			             {"size_bucket", count <= 16 ? "small" : (count <= 256 ? "medium" : "large")}})
			        .Increment();
		}
	}
	explicit Metrics(telemetry::Registry& reg, const std::string& pool)
	    : failures(reg.counter("etrace_worker_failures_total")),
	      lost(reg.counter("etrace_worker_lost_leases_total")),
	      commits(reg.counter("etrace_worker_publications_total", "Publication attempts with confirmed results")),
	      replays(reg.counter("etrace_worker_publication_replays_total", "Already visible matching revisions")),
	      backlog_polls(
	              reg.counter("etrace_worker_backlog_polls_total", "Immediate polls after a confirmed batch")),
	      reused(reg.counter("etrace_worker_reused_nodes_total")),
	      pending(reg.gauge("etrace_worker_pending", "Jobs in the most recent polling batch")),
	      latency(reg.histogram("etrace_worker_run_seconds",
	                            {.005, .01, .025, .05, .1, .25, .5, 1, 2, 5, 10, 30, 60})),
	      load(reg.histogram("etrace_worker_input_seconds", {.001, .005, .025, .1, .5, 1, 5, 10, 30})),
	      solve(reg.histogram("etrace_worker_solver_seconds", {.001, .005, .025, .1, .5, 1, 5, 10, 30})),
	      publish(reg.histogram("etrace_worker_persist_seconds", {.001, .005, .025, .1, .5, 1, 5, 10, 30})),
	      diagnosis_seconds(reg.histogram_family("etrace_diagnosis_seconds")),
	      oldest(reg.gauge("etrace_oldest_pending_seconds", "Age of the oldest eligible job",
	                       {{"worker_pool", pool}})),
	      gaps(reg.counter_family("etrace_evidence_gaps_total")),
	      coverage(reg.counter_family("etrace_coverage_windows_total")),
	      closure(reg.counter_family("etrace_collective_closure_total")) {}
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

void apply_feedback(v1::Diagnosis& result, const v1::SolverPolicy& policy) {
	if (!policy.feedback_available())
		return;
	bool improved = false;
	if (!result.truncated() && verified_edges(result) > policy.previous_semantic_edges()) {
		for (const auto& gap : policy.previous_gaps())
			if (std::ranges::find(result.unknown_reasons(), gap) == result.unknown_reasons().end()) {
				improved = true;
				result.set_closed_gaps(result.closed_gaps() + 1);
			}
	}
	result.set_unproductive_rounds(improved || result.status() == "COMPLETE"
	                                       ? 0
	                                       : std::min(2u, policy.previous_unproductive_rounds() + 1));
}

std::string partition_key(std::string_view tenant, const Job& job) {
	return std::format("{}:{}:{}:{}:{}", tenant, job.request.job_id(), job.request.begin_ns(), job.request.end_ns(),
	                   job.id);
}

class PublicationError : public Error {
public:
	explicit PublicationError(const char* reason, bool retry = false) : Error(reason), retryable(retry) {}
	const bool retryable;
};

v1::WindowInput committed_input(Repository& repo, std::string_view tenant, const Job& job, const SolveBudget& budget) {
	auto rows = repo.artifacts(tenant, job.id, job.revision, job.input_cutoff, ArtifactKind::input, 2);
	if (rows.empty())
		throw PublicationError("committed_snapshot_unavailable", true);
	v1::WindowInput input;
	if (rows.size() != 1 || rows.front().data.size() > (33u << 20) ||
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

bool process_and_confirm(std::stop_token stop, Repository& repo, LeaseCoordinator& coordinator, std::string_view tenant,
                         Job& job, SolveBudget budget, const WorkerOptions& opts, IncrementalSolver& solver,
                         Metrics& metrics, const log::Logger& log) {
	auto acquired = coordinator.acquire(partition_key(tenant, job), opts.worker_id, opts.lease_ttl);
	if (!acquired)
		return false;
	LeaseHeartbeat guard(coordinator, *acquired, opts.lease_ttl, log);
	const auto committed = acquired->committed;
	if (committed.revision > job.revision)
		return false;
	const bool resuming = committed.revision == job.revision;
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
		if (recovery_expired(now()))
			throw PublicationError("committed_recovery_timeout");
		auto input = resuming ? committed_input(repo, tenant, job, budget)
		                      : repo.load(tenant, job, budget.max_events, budget.max_input_bytes);
		if (recovery_expired(now()))
			throw PublicationError("committed_recovery_timeout");
		metrics.load.Observe(std::chrono::duration<double>(Clock::now() - load_start).count());
		metrics.timing("load", "ok", std::chrono::duration<double>(Clock::now() - load_start).count());
		if (resuming) {
			if (!restore_solver_policy(input, budget))
				throw InvalidSnapshot();
		} else {
			for (const auto& ref : opts.references)
				if (ref.diagnosis_id == job.id && ref.revision == job.revision) {
					budget.reference_baseline_ns = ref.baseline_ns;
					budget.reference_model = ref.model;
				}
			pin_solver_policy(input, budget);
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
		if (!resuming)
			seal_snapshot(input, job.input_cutoff);
		input.clear_revision();
		auto bytes = input.SerializeAsString();
		auto fingerprint = sha256_hex(bytes);
		bool same_facts = false;
		if (!resuming && job.previous_snapshot_cutoff > 0 && !job.previous_input_hash.empty()) {
			input.mutable_manifest()->set_cutoff_ns(job.previous_snapshot_cutoff);
			same_facts = sha256_hex(input.SerializeAsString()) == job.previous_input_hash;
			input.mutable_manifest()->set_cutoff_ns(job.input_cutoff);
		}
		input.set_revision(job.revision);
		if (budget.interrupted())
			throw Error("interrupted input load");
		bool changed = !same_facts && fingerprint != job.previous_input_hash;
		if (resuming && !changed)
			throw PublicationError("committed_digest_mismatch");
		v1::Diagnosis diagnosis;
		std::string digest;
		Clock::time_point persist_start;
		if (changed) {
			const auto solve_start = Clock::now();
			if (job.request.has_impact()) {
				if (job.input_cutoff != job.request.impact().input_cutoff_ns() || job.revision != 1)
					throw PublicationError("invalid_impact_revision");
				diagnosis = solve_impact(input, job.request.impact(), budget);
			} else {
				diagnosis = solver.solve(input, budget);
				metrics.reused.Increment(static_cast<double>(solver.reused_nodes()));
			}
			metrics.solve.Observe(std::chrono::duration<double>(Clock::now() - solve_start).count());
			metrics.timing("solve",
			               budget.interrupted()
			                       ? "interrupted"
			                       : (diagnosis.status() == "COMPLETE"
			                                  ? "ok"
			                                  : (diagnosis.status() == "PARTIAL" ? "partial" : "failed")),
			               std::chrono::duration<double>(Clock::now() - solve_start).count());
			if (budget.interrupted())
				throw Error("solve interrupted");
			diagnosis.set_snapshot_ref(fingerprint);
			if (input.has_manifest()) {
				*diagnosis.mutable_manifest() = input.manifest();
				diagnosis.set_snapshot_state("pinned");
				diagnosis.set_snapshot_expires_at_ns(repo.snapshot_expiration(job.input_cutoff));
			}
			diagnosis.set_parent_id(job.request.parent_id());
			diagnosis.set_capture_ref(job.request.capture_ref());
			diagnosis.set_parent_revision(job.request.parent_revision());
			diagnosis.set_round(job.request.round());
			apply_feedback(diagnosis, input.solver_policy());
			if (diagnosis.status() == "COMPLETE" || diagnosis.unproductive_rounds() >= 2 ||
			    job.request.round() >= 3 ||
			    (job.request.trigger_deadline_ns() &&
			     job.request.trigger_deadline_ns() <= job.input_cutoff)) {
				diagnosis.clear_suggested_probe_plan();
				diagnosis.clear_probe_plans();
			}
			digest = sha256_hex(fingerprint + diagnosis.SerializeAsString());
			if (resuming && digest != committed.digest)
				throw PublicationError("committed_digest_mismatch");
			const auto state = readback(repo, tenant, job, diagnosis);
			if (state != Visibility::missing) {
				if (state == Visibility::confirmed)
					metrics.replays.Increment();
				if (state != Visibility::deferred)
					coordinator.settled(*acquired);
				return false;
			}
			if (budget.interrupted())
				throw Error("snapshot save interrupted");
			persist_start = Clock::now();
			if (!resuming)
				repo.save_artifact(tenant, job.id, job.revision, job.input_cutoff, ArtifactKind::input,
				                   {fingerprint, std::move(bytes)});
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
			if (!coordinator.commit(lease, {job.revision, job.input_cutoff, digest})) {
				metrics.lost.Increment();
				log.warn("diagnosis publication rejected",
				         {{"diagnosis", job.id}, {"revision", job.revision}});
				return false;
			}
		}
		if (stop.stop_requested() || !coordinator.valid(lease)) {
			metrics.lost.Increment();
			return false;
		}
		if (budget.interrupted() || recovery_expired(now()))
			throw Error("publication timed out");
		try {
			repo.publish(tenant, job, diagnosis, same_facts ? job.previous_input_hash : fingerprint);
		} catch (const RequestConflict&) {
			throw;
		} catch (const std::exception& e) {
			if (!changed)
				throw;
			log.warn("publication acknowledgement unavailable",
			         {{"diagnosis", job.id}, {"revision", job.revision}, {"err", e}});
		}
		if (!changed)
			return false;
		const auto read_start = Clock::now();
		const auto state = readback(repo, tenant, job, diagnosis);
		metrics.timing("visibility", state == Visibility::confirmed ? "ok" : "unconfirmed",
		               std::chrono::duration<double>(Clock::now() - read_start).count());
		if (state == Visibility::missing)
			throw PublicationError("publication_unconfirmed", true);
		if (state == Visibility::confirmed) {
			metrics.commits.Increment();
			metrics.observe(diagnosis, input);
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
	telemetry::Registry fallback(false);
	Metrics metrics(opts.registry ? *opts.registry : fallback, opts.pool);
	IncrementalSolver solver;
	constexpr size_t max_backlog_polls = 3;
	size_t backlog_polls = 0;
	while (!stop.stop_requested()) {
		try {
			auto jobs = repository.pending(tenant, opts.batch_limit);
			metrics.pending.Set(static_cast<double>(jobs.size()));
			const auto oldest = jobs.empty() ? 0 : jobs.front().oldest_pending_ns;
			metrics.oldest.Set(
			        oldest > 0 ? std::max(0., static_cast<double>(unix_nano(now()) - oldest) / 1e9) : 0.);
			size_t confirmed = 0;
			const auto dequeued = Clock::now();
			for (auto& job : jobs) {
				if (stop.stop_requested())
					break;
				auto started = Clock::now();
				metrics.timing("queue_after_poll", "ok",
				               std::chrono::duration<double>(started - dequeued).count());
				const auto before = confirmed;
				try {
					confirmed += process_and_confirm(stop, repository, coordinator, tenant, job,
					                                 budget, opts, solver, metrics, log);
				} catch (const std::exception& e) {
					metrics.failures.Increment();
					log.warn("worker coordination failed", {{"diagnosis", job.id}, {"err", e}});
				}
				metrics.timing("total", before == confirmed ? "deferred" : "published",
				               std::chrono::duration<double>(Clock::now() - started).count());
				metrics.latency.Observe(std::chrono::duration<double>(Clock::now() - started).count());
			}
			// ClickHouse caps a single job at half the requested batch.
			if (confirmed >= std::max<size_t>(1, opts.batch_limit / 2) &&
			    backlog_polls < max_backlog_polls && !stop.stop_requested()) {
				++backlog_polls;
				metrics.backlog_polls.Increment();
				continue;
			}
		} catch (const std::exception& e) {
			metrics.failures.Increment();
			log.warn("diagnosis polling failed", {{"err", e}});
		}
		backlog_polls = 0;
		sleep_for(stop, interval);
	}
}

void run_worker(std::stop_token stop, Repository& repository, std::string_view tenant, Duration interval,
                const SolveBudget& budget, const log::Logger& log) {
	LocalLeaseCoordinator local;
	run_worker(stop, repository, local, tenant, interval, budget, WorkerOptions{}, log);
}
}  // namespace etrace::causality
