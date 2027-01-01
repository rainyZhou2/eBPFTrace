#include "query/evidence_health.h"

#include <algorithm>
#include "causality/v1/diagnosis.pb.h"
#include "core/causality/facts.h"
#include "core/causality/ingest.h"

namespace etrace::query {

EvidenceHealth missing_heartbeat() {
	return {"NO_OBSERVATION", "No heartbeat is visible in the last five minutes.",
	        "Verify the job and node, session binding and Collector delivery. Missing heartbeats cannot prove that "
	        "collection was disabled."};
}

EvidenceHealth heartbeat_health(const causality::v1::Event& event, int64_t now_ns) {
	const auto range = causality::time_range(event.stamp());
	const auto& caps = event.capabilities();
	const auto& stats = caps.telemetry();
	constexpr auto stale_after_ns = std::chrono::nanoseconds(3 * causality::kCapabilityInterval).count();
	if (!range || !event.stamp().calibration_epoch() || range->earliest <= 0 || range->earliest > now_ns ||
	    (stats.clock_source() != "configured" && !stats.clock_synced()))
		return {"CLOCK_UNKNOWN", "Heartbeat age cannot be verified.",
		        "Check clock synchronization, sample age and host clock changes before comparing nodes."};
	const auto deadline = now_ns - stale_after_ns;
	if (range->latest < deadline)
		return {"STALE", "This heartbeat is older than three collection intervals.",
		        "Check for a newer sequence, Agent restarts, spool backlog and Collector connectivity."};
	if (range->earliest < deadline)
		return {"AGE_UNCERTAIN", "Clock uncertainty overlaps the heartbeat freshness limit.",
		        "Check the host clock error and wait for the next heartbeat."};
	if (stats.total_gaps() || stats.lost_records())
		return {"LOSS_REPORTED", "The Agent reported gaps or lost records during this session.",
		        "Check whether the missing ranges intersect this diagnosis before attributing a wait."};
	if (stats.policy_state() == "DEGRADED")
		return {"DEGRADED", "Adaptive capture is restricted.",
		        "Check the freeze switch, queue pressure, probe costs and the last plan outcome."};
	if (!caps.sources().empty() &&
	    std::ranges::none_of(caps.sources(), [](const auto& source) { return source.active(); }))
		return {"NO_ACTIVE_SOURCE", "None of the listed probes was active at capture time.",
		        "Review the local allowlist, probe prerequisites and startup requirements."};
	if (!stats.clock_synced())
		return {"CONFIGURED_CLOCK", "Heartbeat timing uses a configured clock bound.",
		        "Verify host synchronization independently before drawing cross-node conclusions."};
	return {"OBSERVED", "A recent heartbeat was observed.",
	        "Check the target interval and coverage separately. A heartbeat cannot establish complete delivery."};
}

EvidenceHealth diagnosis_health(const causality::v1::Diagnosis& report) {
	const auto& status = report.status();
	const auto has = [&](std::string_view reason) {
		return std::ranges::find(report.unknown_reasons(), reason) != report.unknown_reasons().end();
	};
	if (status == "QUEUED" || status == "RUNNING")
		return {status == "QUEUED" ? "QUEUED" : "RUNNING", "No result has been published yet.",
		        "Wait for the worker. If the queue stops moving, check its job scope and Lease."};
	if (status == "CANCELLED")
		return {"CANCELLED", "The diagnosis was cancelled.",
		        "Open an earlier revision or submit a new request."};
	if (status == "RETRYING")
		return {"RETRYING", "The worker scheduled another attempt.",
		        "Check the retry time and the reported failure before resubmitting."};
	if (has("diagnosis_timeout") || has("committed_recovery_timeout"))
		return {"TIMED_OUT", "The worker exhausted its time budget.",
		        "Check storage latency and worker load, then retry with a narrower window."};
	if (has("publication_conflict") || has("committed_digest_mismatch") || has("committed_snapshot_invalid"))
		return {"CONFLICT", "The pinned revision could not be verified.",
		        "Compare the sealed artifact, solver version and Lease publication before retrying."};
	if (status == "FAILED")
		return {"FAILED", "No verified diagnosis was published.",
		        "Inspect the failure code and the worker's last attempt."};
	if (report.truncated() || has("budget_exhausted"))
		return {"TRUNCATED", "A processing limit cut the investigation short.",
		        "Narrow the time window and inspect traversal boundaries before raising budgets."};
	if (has("target_not_observed"))
		return {"TARGET_MISSING", "The target was not observed in the selected window.",
		        "Check job identity, target sequence, capture time and retention. Review the node heartbeat "
		        "under Collection."};
	if (report.coverage().conflicting_ids() || has("conflicting_event_ids"))
		return {"CONFLICT", "Multiple facts claimed the same identity.",
		        "Inspect the source instance and restart history. Do not merge conflicting observations."};
	if (has("nccl_proxy_early_completion"))
		return {"COLLECTIVE_INCOMPLETE", "The NCCL proxy reported completion before the GPU kernel ended.",
		        "Compare the proxy and CUPTI records for the same launch token. Check clock bounds and "
		        "use channel-level measurements to investigate waits."};
	if (has("unbounded_clock_duration") || has("clock_order_conflict") || has("uncertain_clock_duration"))
		return {"CLOCK_UNKNOWN", "The observed clock bounds cannot establish event order.",
		        "Compare raw timestamps, calibration epochs and synchronization error on the affected nodes."};
	if (report.coverage().sources_with_gaps() || report.coverage().rejected_events() || has("coverage_gap"))
		return {"INCOMPLETE", "Some evidence was lost or rejected.",
		        "Check delivery gaps, source sequences and buffer drops. Review the affected graph "
		        "boundaries."};
	if (has("unverified_resource_lifetime"))
		return {"LIFETIME_UNKNOWN", "The resource lifetime could not be verified.",
		        "Collect creation and teardown records for the same process and resource generation."};
	if (has("unverified_device_prefix"))
		return {"DEVICE_COVERAGE", "The device timeline has an unverified prefix.",
		        "Check device ownership, dropped activity buffers and the post-flush watermark."};
	if (has("incomplete_collective") || has("collective_descriptor_conflict"))
		return {"COLLECTIVE_INCOMPLETE", "Collective membership or phase evidence is incomplete.",
		        "Compare communicator epochs and expected ranks, then inspect each missing phase."};
	if (has("incomplete_wait_predicate"))
		return {"WAIT_UNRESOLVED", "The event that satisfied the wait is unknown.",
		        "Inspect the blocked thread, wakeup and release evidence for the same wait instance."};
	if (status != "COMPLETE" || !report.unknown_reasons().empty())
		return {"INCOMPLETE", "The available facts do not resolve every dependency.",
		        "Inspect the missing evidence and probe recommendations. The Agent must authorize any "
		        "additional collection."};
	if (report.has_critical_path_delay_ns() && !report.critical_path_delay_ns() &&
	    report.reference_baseline_ns() > 0 && !report.reference_model().empty())
		return {"NO_EXCESS_DELAY", "The measured critical path matched its reference.",
		        "This comparison applies only to the selected target and reference model."};
	return {"COMPLETE", "The requested evidence path was resolved.",
	        "Compare with a measured baseline before interpreting latency as a regression."};
}
}  // namespace etrace::query
